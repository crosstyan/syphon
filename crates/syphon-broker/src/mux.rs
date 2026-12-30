use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::protocol::{
    AgentHeartbeat, MuxHttpRequestHead, MuxHttpResponseHead, MuxTcpOpen, MuxTcpOpenAck,
};

/// Maximum single `Data` payload frame (64 KiB) to avoid cross-stream head-of-line blocking.
pub const MAX_DATA_CHUNK: usize = 64 * 1024;
/// Hard ceiling on any control or data frame payload (256 KiB) to prevent OOM on malformed input.
pub const MAX_FRAME_LEN: usize = 256 * 1024;
/// Per-stream credit window (512 KiB = 8 x 64 KiB frames) — bounds per-stream RAM on 419 MB boxes.
pub const INITIAL_STREAM_WINDOW: usize = 512 * 1024;
/// Send batched `WindowUpdate` once at least 128 KiB has been drained by the stream consumer.
const WINDOW_UPDATE_BATCH: usize = 128 * 1024;
/// Maximum concurrent active streams per mux connection.
const MAX_ACTIVE_STREAMS: usize = 128;
/// Socket write timeout for mux frame batches.
const MUX_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// Coalesced socket write batch cap.
const WRITE_BATCH_MAX: usize = 128 * 1024;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    Hello = 0x01,
    Heartbeat = 0x02,
    Ping = 0x03,
    Pong = 0x04,
    HttpReqHead = 0x10,
    HttpRespHead = 0x11,
    TcpOpen = 0x12,
    TcpOpenAck = 0x13,
    Data = 0x20,
    Fin = 0x21,
    Reset = 0x22,
    WindowUpdate = 0x23,
}

impl FrameType {
    fn from_u8(v: u8) -> Result<Self> {
        Ok(match v {
            0x01 => Self::Hello,
            0x02 => Self::Heartbeat,
            0x03 => Self::Ping,
            0x04 => Self::Pong,
            0x10 => Self::HttpReqHead,
            0x11 => Self::HttpRespHead,
            0x12 => Self::TcpOpen,
            0x13 => Self::TcpOpenAck,
            0x20 => Self::Data,
            0x21 => Self::Fin,
            0x22 => Self::Reset,
            0x23 => Self::WindowUpdate,
            other => bail!("unknown mux frame type 0x{other:02x}"),
        })
    }
}

#[derive(Debug, Clone)]
pub struct RawFrame {
    pub frame_type: FrameType,
    pub stream_id: u32,
    pub payload: Bytes,
}

impl RawFrame {
    pub fn json<T: Serialize>(frame_type: FrameType, stream_id: u32, val: &T) -> Result<Self> {
        let bytes = serde_json::to_vec(val).context("failed to serialize mux JSON frame")?;
        if bytes.len() > MAX_FRAME_LEN {
            bail!(
                "mux JSON frame exceeds MAX_FRAME_LEN ({} bytes)",
                bytes.len()
            );
        }
        Ok(Self {
            frame_type,
            stream_id,
            payload: Bytes::from(bytes),
        })
    }

    pub fn decode_json<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.payload).context("failed to decode mux JSON frame")
    }
}

pub async fn read_raw_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<RawFrame>> {
    let mut hdr = [0u8; 9];
    match reader.read_exact(&mut hdr).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e).context("mux header read failed"),
    }
    let frame_type = FrameType::from_u8(hdr[0])?;
    let stream_id = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let len = u32::from_be_bytes([hdr[5], hdr[6], hdr[7], hdr[8]]) as usize;
    if len > MAX_FRAME_LEN {
        bail!("mux frame payload len {len} exceeds MAX_FRAME_LEN {MAX_FRAME_LEN}");
    }
    let mut buf = vec![0u8; len];
    if len > 0 {
        reader
            .read_exact(&mut buf)
            .await
            .context("mux payload read failed")?;
    }
    Ok(Some(RawFrame {
        frame_type,
        stream_id,
        payload: Bytes::from(buf),
    }))
}

pub async fn write_raw_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &RawFrame,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(9 + frame.payload.len());
    encode_frame_into(&mut buf, frame);
    timeout(MUX_WRITE_TIMEOUT, async {
        writer.write_all(&buf).await?;
        writer.flush().await
    })
    .await
    .map_err(|_| anyhow!("mux frame write timed out"))?
    .context("mux frame write failed")
}

fn encode_frame_into(buf: &mut BytesMut, frame: &RawFrame) {
    buf.put_u8(frame.frame_type as u8);
    buf.put_u32(frame.stream_id);
    buf.put_u32(frame.payload.len() as u32);
    buf.extend_from_slice(&frame.payload);
}

enum InboundEvent {
    Data(Bytes),
    Fin,
    Reset(String),
}

struct StreamState {
    send_window: AtomicUsize,
    recv_allowance: AtomicUsize,
    peer_reset: AtomicBool,
    peer_fin: AtomicBool,
    reader_done: AtomicBool,
    writer_done: AtomicBool,
    window_notify: Notify,
    head_tx: Mutex<Option<(FrameType, oneshot::Sender<Bytes>)>>,
    inbound_tx: mpsc::UnboundedSender<InboundEvent>,
    reset_reason: Mutex<Option<String>>,
}

impl StreamState {
    fn new(
        expected_head: Option<(FrameType, oneshot::Sender<Bytes>)>,
        inbound_tx: mpsc::UnboundedSender<InboundEvent>,
    ) -> Self {
        Self {
            send_window: AtomicUsize::new(INITIAL_STREAM_WINDOW),
            recv_allowance: AtomicUsize::new(INITIAL_STREAM_WINDOW),
            peer_reset: AtomicBool::new(false),
            peer_fin: AtomicBool::new(false),
            reader_done: AtomicBool::new(false),
            writer_done: AtomicBool::new(false),
            window_notify: Notify::new(),
            head_tx: Mutex::new(expected_head),
            inbound_tx,
            reset_reason: Mutex::new(None),
        }
    }
}

fn maybe_retire_stream(inner: &MuxInner, stream_id: u32, state: &StreamState) {
    if state.reader_done.load(Ordering::Acquire) && state.writer_done.load(Ordering::Acquire) {
        inner.streams.remove(&stream_id);
    }
}

pub enum IncomingMuxRequest {
    Http {
        stream_id: u32,
        head: MuxHttpRequestHead,
        writer: MuxStreamWriter,
        reader: MuxStreamReader,
    },
    Tcp {
        stream_id: u32,
        open: MuxTcpOpen,
        writer: MuxStreamWriter,
        reader: MuxStreamReader,
    },
}

pub enum MuxControlEvent {
    Heartbeat(Box<AgentHeartbeat>),
    Pong { rtt_ms: f64 },
}

#[derive(Clone)]
pub struct MuxHandle {
    inner: Arc<MuxInner>,
}

struct MuxInner {
    out_tx: mpsc::Sender<RawFrame>,
    next_id: AtomicU32,
    closed: AtomicBool,
    close_notify: Notify,
    streams: DashMap<u32, Arc<StreamState>>,
}

impl MuxHandle {
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    pub async fn send_heartbeat(&self, hb: &AgentHeartbeat) -> Result<()> {
        let frame = RawFrame::json(FrameType::Heartbeat, 0, hb)?;
        self.send_frame(frame).await
    }

    pub async fn send_ping(&self, now_nanos: u64) -> Result<()> {
        self.send_frame(RawFrame {
            frame_type: FrameType::Ping,
            stream_id: 0,
            payload: Bytes::copy_from_slice(&now_nanos.to_be_bytes()),
        })
        .await
    }

    /// Initiate an outbound multiplexed HTTP request stream, returning the writer for request
    /// body chunks (if `head.has_body`), a `oneshot::Receiver` for the `MuxHttpResponseHead`,
    /// and the backpressured response body reader.
    pub async fn open_http_request(
        &self,
        head: &MuxHttpRequestHead,
    ) -> Result<(
        MuxStreamWriter,
        oneshot::Receiver<Result<MuxHttpResponseHead>>,
        MuxStreamReader,
    )> {
        let (stream_id, writer, reader, raw_head_rx) =
            self.allocate_outbound_stream(FrameType::HttpRespHead)?;
        let req_frame = RawFrame::json(FrameType::HttpReqHead, stream_id, head)?;
        if let Err(e) = self.send_frame(req_frame).await {
            self.inner.streams.remove(&stream_id);
            return Err(e);
        }

        let (resp_tx, resp_rx) = oneshot::channel();
        tokio::spawn(async move {
            let mapped = match raw_head_rx.await {
                Ok(bytes) => serde_json::from_slice::<MuxHttpResponseHead>(&bytes)
                    .context("invalid MuxHttpResponseHead JSON"),
                Err(_) => Err(anyhow!("mux stream closed before HTTP response headers")),
            };
            let _ = resp_tx.send(mapped);
        });

        Ok((writer, resp_rx, reader))
    }

    /// Initiate an outbound multiplexed TCP stream to `target`, awaiting the remote `MuxTcpOpenAck`
    /// and returning an `AsyncRead + AsyncWrite` duplex stream.
    pub async fn open_tcp_stream(&self, target: &str) -> Result<MuxDuplexStream> {
        let (stream_id, writer, reader, raw_head_rx) =
            self.allocate_outbound_stream(FrameType::TcpOpenAck)?;
        let open_frame = RawFrame::json(
            FrameType::TcpOpen,
            stream_id,
            &MuxTcpOpen {
                target: target.to_string(),
            },
        )?;
        if let Err(e) = self.send_frame(open_frame).await {
            self.inner.streams.remove(&stream_id);
            return Err(e);
        }

        let raw = raw_head_rx
            .await
            .map_err(|_| anyhow!("mux closed while waiting for TcpOpenAck"))?;
        let ack: MuxTcpOpenAck =
            serde_json::from_slice(&raw).context("invalid MuxTcpOpenAck JSON")?;
        if !ack.ok {
            self.inner.streams.remove(&stream_id);
            bail!(
                "remote rejected TCP target {target:?}: {}",
                ack.error.unwrap_or_else(|| "forbidden".to_string())
            );
        }

        Ok(MuxDuplexStream::new(reader, writer))
    }

    pub async fn send_http_response_head(
        &self,
        stream_id: u32,
        head: &MuxHttpResponseHead,
    ) -> Result<()> {
        let frame = RawFrame::json(FrameType::HttpRespHead, stream_id, head)?;
        self.send_frame(frame).await
    }

    pub async fn send_tcp_open_ack(&self, stream_id: u32, ack: &MuxTcpOpenAck) -> Result<()> {
        let frame = RawFrame::json(FrameType::TcpOpenAck, stream_id, ack)?;
        self.send_frame(frame).await
    }

    fn allocate_outbound_stream(
        &self,
        expected_head_type: FrameType,
    ) -> Result<(
        u32,
        MuxStreamWriter,
        MuxStreamReader,
        oneshot::Receiver<Bytes>,
    )> {
        if self.is_closed() {
            bail!("mux connection is closed");
        }
        if self.inner.streams.len() >= MAX_ACTIVE_STREAMS {
            bail!("mux active stream limit ({MAX_ACTIVE_STREAMS}) reached");
        }
        let stream_id = self.inner.next_id.fetch_add(2, Ordering::Relaxed);
        let (head_tx, head_rx) = oneshot::channel();
        let (in_tx, in_rx) = mpsc::unbounded_channel();
        let state = Arc::new(StreamState::new(Some((expected_head_type, head_tx)), in_tx));
        self.inner.streams.insert(stream_id, state.clone());

        let writer = MuxStreamWriter {
            stream_id,
            inner: self.inner.clone(),
            state: state.clone(),
            finished: false,
        };
        let reader = MuxStreamReader {
            stream_id,
            inner: self.inner.clone(),
            state,
            rx: in_rx,
            unacked_consumed: 0,
            eof: false,
        };
        Ok((stream_id, writer, reader, head_rx))
    }

    async fn send_frame(&self, frame: RawFrame) -> Result<()> {
        if self.is_closed() {
            bail!("mux connection closed");
        }
        self.inner
            .out_tx
            .send(frame)
            .await
            .map_err(|_| anyhow!("mux writer channel closed"))
    }
}

pub struct MuxStreamWriter {
    stream_id: u32,
    inner: Arc<MuxInner>,
    state: Arc<StreamState>,
    finished: bool,
}

impl MuxStreamWriter {
    pub fn stream_id(&self) -> u32 {
        self.stream_id
    }

    /// Write `data` in `<= 64 KiB` frames while respecting the remote receiver's credit window.
    pub async fn write_chunk(&mut self, mut data: Bytes) -> io::Result<()> {
        while !data.is_empty() {
            let permit = self
                .acquire_send_window(data.len().min(MAX_DATA_CHUNK))
                .await?;
            let chunk = data.split_to(permit);
            self.inner
                .out_tx
                .send(RawFrame {
                    frame_type: FrameType::Data,
                    stream_id: self.stream_id,
                    payload: chunk,
                })
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "mux writer closed"))?;
        }
        Ok(())
    }

    pub async fn finish(&mut self) -> io::Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        self.state.writer_done.store(true, Ordering::Release);
        maybe_retire_stream(&self.inner, self.stream_id, &self.state);
        self.inner
            .out_tx
            .send(RawFrame {
                frame_type: FrameType::Fin,
                stream_id: self.stream_id,
                payload: Bytes::new(),
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "mux writer closed"))
    }

    pub async fn reset(&mut self, reason: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.state.writer_done.store(true, Ordering::Release);
        self.inner.streams.remove(&self.stream_id);
        let _ = self
            .inner
            .out_tx
            .send(RawFrame {
                frame_type: FrameType::Reset,
                stream_id: self.stream_id,
                payload: Bytes::copy_from_slice(reason.as_bytes()),
            })
            .await;
    }

    async fn acquire_send_window(&self, desired: usize) -> io::Result<usize> {
        loop {
            let notified = self.state.window_notify.notified();
            let closed_notified = self.inner.close_notify.notified();
            tokio::pin!(notified);
            tokio::pin!(closed_notified);
            notified.as_mut().enable();
            closed_notified.as_mut().enable();

            if self.inner.closed.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "mux session closed",
                ));
            }
            if self.state.peer_reset.load(Ordering::Acquire) {
                let reason = self
                    .state
                    .reset_reason
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "stream reset by peer".to_string());
                return Err(io::Error::new(io::ErrorKind::ConnectionReset, reason));
            }

            let cur = self.state.send_window.load(Ordering::Acquire);
            if cur > 0 {
                let take = cur.min(desired);
                if self
                    .state
                    .send_window
                    .compare_exchange(cur, cur - take, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Ok(take);
                }
                continue;
            }

            tokio::select! {
                _ = &mut notified => {}
                _ = &mut closed_notified => {}
            }
        }
    }
}

impl Drop for MuxStreamWriter {
    fn drop(&mut self) {
        self.state.writer_done.store(true, Ordering::Release);
        maybe_retire_stream(&self.inner, self.stream_id, &self.state);
        if !self.finished && !self.inner.closed.load(Ordering::Acquire) {
            self.inner.streams.remove(&self.stream_id);
            let _ = self.inner.out_tx.try_send(RawFrame {
                frame_type: FrameType::Reset,
                stream_id: self.stream_id,
                payload: Bytes::from_static(b"writer dropped"),
            });
        }
    }
}

pub struct MuxStreamReader {
    stream_id: u32,
    inner: Arc<MuxInner>,
    state: Arc<StreamState>,
    rx: mpsc::UnboundedReceiver<InboundEvent>,
    unacked_consumed: usize,
    eof: bool,
}

impl MuxStreamReader {
    pub fn mark_empty_eof(&mut self) {
        self.eof = true;
        self.state.reader_done.store(true, Ordering::Release);
        maybe_retire_stream(&self.inner, self.stream_id, &self.state);
    }

    pub async fn next_chunk(&mut self) -> io::Result<Option<Bytes>> {
        if self.eof {
            return Ok(None);
        }
        match self.rx.recv().await {
            Some(InboundEvent::Data(chunk)) => {
                self.ack_consumed(chunk.len());
                Ok(Some(chunk))
            }
            Some(InboundEvent::Fin) => {
                self.eof = true;
                self.state.reader_done.store(true, Ordering::Release);
                maybe_retire_stream(&self.inner, self.stream_id, &self.state);
                Ok(None)
            }
            Some(InboundEvent::Reset(msg)) => {
                self.eof = true;
                self.state.reader_done.store(true, Ordering::Release);
                self.inner.streams.remove(&self.stream_id);
                Err(io::Error::new(io::ErrorKind::ConnectionReset, msg))
            }
            None => {
                self.eof = true;
                self.state.reader_done.store(true, Ordering::Release);
                maybe_retire_stream(&self.inner, self.stream_id, &self.state);
                if self.state.peer_fin.load(Ordering::Acquire) {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "mux connection closed before stream Fin",
                    ))
                }
            }
        }
    }

    fn ack_consumed(&mut self, len: usize) {
        self.unacked_consumed += len;
        if self.unacked_consumed >= WINDOW_UPDATE_BATCH
            && !self.state.peer_fin.load(Ordering::Acquire)
        {
            let inc = self.unacked_consumed;
            self.unacked_consumed = 0;
            self.state.recv_allowance.fetch_add(inc, Ordering::AcqRel);
            let _ = self.inner.out_tx.try_send(RawFrame {
                frame_type: FrameType::WindowUpdate,
                stream_id: self.stream_id,
                payload: Bytes::copy_from_slice(&(inc as u32).to_be_bytes()),
            });
        }
    }
}

impl Drop for MuxStreamReader {
    fn drop(&mut self) {
        self.state.reader_done.store(true, Ordering::Release);
        maybe_retire_stream(&self.inner, self.stream_id, &self.state);
        if !self.eof
            && !self.state.peer_fin.load(Ordering::Acquire)
            && !self.state.peer_reset.load(Ordering::Acquire)
            && !self.inner.closed.load(Ordering::Acquire)
        {
            self.inner.streams.remove(&self.stream_id);
            let _ = self.inner.out_tx.try_send(RawFrame {
                frame_type: FrameType::Reset,
                stream_id: self.stream_id,
                payload: Bytes::from_static(b"reader cancelled"),
            });
        }
    }
}

type BoxedReadFut =
    Pin<Box<dyn std::future::Future<Output = (MuxStreamReader, io::Result<Option<Bytes>>)> + Send>>;
type BoxedWriteFut =
    Pin<Box<dyn std::future::Future<Output = (MuxStreamWriter, io::Result<()>)> + Send>>;

/// Adapts `(MuxStreamReader, MuxStreamWriter)` into a standard `tokio::io::{AsyncRead, AsyncWrite}`
/// byte stream for `tokio::io::copy_bidirectional` in `proxy-tcp` and agent TCP target forwarding.
pub struct MuxDuplexStream {
    read_buf: Bytes,
    read_fut: Option<BoxedReadFut>,
    reader: Option<MuxStreamReader>,
    write_fut: Option<BoxedWriteFut>,
    shutdown_fut: Option<BoxedWriteFut>,
    writer: Option<MuxStreamWriter>,
}

impl MuxDuplexStream {
    pub fn new(reader: MuxStreamReader, writer: MuxStreamWriter) -> Self {
        Self {
            read_buf: Bytes::new(),
            read_fut: None,
            reader: Some(reader),
            write_fut: None,
            shutdown_fut: None,
            writer: Some(writer),
        }
    }
}

impl AsyncRead for MuxDuplexStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if !self.read_buf.is_empty() {
                let take = self.read_buf.len().min(buf.remaining());
                let slice = self.read_buf.split_to(take);
                buf.put_slice(&slice);
                return Poll::Ready(Ok(()));
            }
            if self.read_fut.is_none() {
                let Some(mut reader) = self.reader.take() else {
                    return Poll::Ready(Ok(()));
                };
                self.read_fut = Some(Box::pin(async move {
                    let res = reader.next_chunk().await;
                    (reader, res)
                }));
            }
            let fut = self.read_fut.as_mut().expect("read_fut populated");
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready((reader, res)) => {
                    self.read_fut = None;
                    match res {
                        Ok(Some(chunk)) => {
                            self.reader = Some(reader);
                            if chunk.is_empty() {
                                continue;
                            }
                            self.read_buf = chunk;
                        }
                        Ok(None) => {
                            // EOF reached
                            return Poll::Ready(Ok(()));
                        }
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
            }
        }
    }
}

impl AsyncWrite for MuxDuplexStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if let Some(fut) = self.write_fut.as_mut() {
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready((writer, res)) => {
                    self.write_fut = None;
                    self.writer = Some(writer);
                    if let Err(e) = res {
                        return Poll::Ready(Err(e));
                    }
                }
            }
        }

        let Some(mut writer) = self.writer.take() else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "mux duplex writer already shut down",
            )));
        };
        let take = data.len().min(MAX_DATA_CHUNK);
        let chunk = Bytes::copy_from_slice(&data[..take]);
        let mut fut = Box::pin(async move {
            let res = writer.write_chunk(chunk).await;
            (writer, res)
        });
        match fut.as_mut().poll(cx) {
            Poll::Ready((w, res)) => {
                self.writer = Some(w);
                Poll::Ready(res.map(|()| take))
            }
            Poll::Pending => {
                self.write_fut = Some(fut);
                // Chunk ownership moved into write_fut; report accepted bytes so caller advances,
                // and any subsequent poll_write/poll_flush/poll_shutdown drains write_fut first.
                Poll::Ready(Ok(take))
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        if let Some(fut) = self.write_fut.as_mut() {
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready((writer, res)) => {
                    self.write_fut = None;
                    self.writer = Some(writer);
                    return Poll::Ready(res);
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        if self.as_mut().poll_flush(cx).is_pending() {
            return Poll::Pending;
        }
        if self.shutdown_fut.is_none() {
            let Some(mut writer) = self.writer.take() else {
                return Poll::Ready(Ok(()));
            };
            self.shutdown_fut = Some(Box::pin(async move {
                let res = writer.finish().await;
                (writer, res)
            }));
        }
        let fut = self.shutdown_fut.as_mut().expect("shutdown_fut populated");
        match fut.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready((_writer, res)) => {
                self.shutdown_fut = None;
                Poll::Ready(res)
            }
        }
    }
}

/// Spawn the multiplexed reader/writer driver over an upgraded connection.
/// `odd_stream_ids = true` for the Hub (`1, 3, 5...`), `false` for the Agent (`2, 4, 6...`).
pub fn spawn_mux_session<IO>(
    io: IO,
    odd_stream_ids: bool,
    now_nanos_fn: Arc<dyn Fn() -> u64 + Send + Sync>,
    cancel: CancellationToken,
) -> (
    MuxHandle,
    mpsc::Receiver<IncomingMuxRequest>,
    mpsc::Receiver<MuxControlEvent>,
)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut rd, mut wr) = tokio::io::split(io);
    let (out_tx, mut out_rx) = mpsc::channel::<RawFrame>(256);
    let (req_tx, req_rx) = mpsc::channel::<IncomingMuxRequest>(64);
    let (ctrl_tx, ctrl_rx) = mpsc::channel::<MuxControlEvent>(32);

    let inner = Arc::new(MuxInner {
        out_tx,
        next_id: AtomicU32::new(if odd_stream_ids { 1 } else { 2 }),
        closed: AtomicBool::new(false),
        close_notify: Notify::new(),
        streams: DashMap::new(),
    });

    // Coalescing frame writer task
    let writer_inner = inner.clone();
    let writer_cancel = cancel.clone();
    tokio::spawn(async move {
        let mut batch = BytesMut::with_capacity(WRITE_BATCH_MAX);
        loop {
            let maybe_first = tokio::select! {
                _ = writer_cancel.cancelled() => None,
                f = out_rx.recv() => f,
            };
            let Some(first) = maybe_first else {
                break;
            };
            batch.clear();
            encode_frame_into(&mut batch, &first);
            while batch.len() < WRITE_BATCH_MAX {
                match out_rx.try_recv() {
                    Ok(next) => encode_frame_into(&mut batch, &next),
                    Err(_) => break,
                }
            }
            let write_res = timeout(MUX_WRITE_TIMEOUT, async {
                wr.write_all(&batch).await?;
                wr.flush().await
            })
            .await;
            if write_res.is_err() || write_res.unwrap().is_err() {
                break;
            }
        }
        let _ = wr.shutdown().await;
        teardown_mux(&writer_inner);
    });

    // Central frame reader / demux task (never blocks on slow individual streams)
    let reader_inner = inner.clone();
    let reader_cancel = cancel;
    tokio::spawn(async move {
        loop {
            let next_frame = tokio::select! {
                _ = reader_cancel.cancelled() => break,
                r = read_raw_frame(&mut rd) => r,
            };
            let Ok(Some(frame)) = next_frame else {
                break;
            };
            match frame.frame_type {
                FrameType::Hello => {}
                FrameType::Heartbeat => {
                    if let Ok(hb) = frame.decode_json::<AgentHeartbeat>() {
                        let _ = ctrl_tx.try_send(MuxControlEvent::Heartbeat(Box::new(hb)));
                    }
                }
                FrameType::Ping => {
                    let _ = reader_inner.out_tx.try_send(RawFrame {
                        frame_type: FrameType::Pong,
                        stream_id: 0,
                        payload: frame.payload,
                    });
                }
                FrameType::Pong => {
                    if frame.payload.len() == 8 {
                        let sent_ns = u64::from_be_bytes(frame.payload[..8].try_into().unwrap());
                        let now_ns = now_nanos_fn();
                        let rtt_ms = now_ns.saturating_sub(sent_ns) as f64 / 1_000_000.0;
                        let _ = ctrl_tx.try_send(MuxControlEvent::Pong { rtt_ms });
                    }
                }
                FrameType::HttpReqHead => {
                    if reader_inner.streams.len() >= MAX_ACTIVE_STREAMS {
                        let _ = reader_inner.out_tx.try_send(RawFrame {
                            frame_type: FrameType::Reset,
                            stream_id: frame.stream_id,
                            payload: Bytes::from_static(b"too many active mux streams"),
                        });
                        continue;
                    }
                    let Ok(head) = frame.decode_json::<MuxHttpRequestHead>() else {
                        let _ = reader_inner.out_tx.try_send(RawFrame {
                            frame_type: FrameType::Reset,
                            stream_id: frame.stream_id,
                            payload: Bytes::from_static(b"malformed HttpReqHead"),
                        });
                        continue;
                    };
                    let (writer, mut reader) =
                        register_inbound_stream(&reader_inner, frame.stream_id);
                    if !head.has_body {
                        reader.state.peer_fin.store(true, Ordering::Release);
                        reader.mark_empty_eof();
                    }
                    if req_tx
                        .try_send(IncomingMuxRequest::Http {
                            stream_id: frame.stream_id,
                            head,
                            writer,
                            reader,
                        })
                        .is_err()
                    {
                        let _ = reader_inner.out_tx.try_send(RawFrame {
                            frame_type: FrameType::Reset,
                            stream_id: frame.stream_id,
                            payload: Bytes::from_static(b"request queue full"),
                        });
                    }
                }
                FrameType::TcpOpen => {
                    if reader_inner.streams.len() >= MAX_ACTIVE_STREAMS {
                        let _ = reader_inner.out_tx.try_send(RawFrame {
                            frame_type: FrameType::Reset,
                            stream_id: frame.stream_id,
                            payload: Bytes::from_static(b"too many active mux streams"),
                        });
                        continue;
                    }
                    let Ok(open) = frame.decode_json::<MuxTcpOpen>() else {
                        continue;
                    };
                    let (writer, reader) = register_inbound_stream(&reader_inner, frame.stream_id);
                    let _ = req_tx.try_send(IncomingMuxRequest::Tcp {
                        stream_id: frame.stream_id,
                        open,
                        writer,
                        reader,
                    });
                }
                FrameType::HttpRespHead | FrameType::TcpOpenAck => {
                    if let Some(st) = reader_inner.streams.get(&frame.stream_id) {
                        let maybe_tx = st.head_tx.lock().take();
                        if let Some((expected_ty, tx)) = maybe_tx
                            && expected_ty == frame.frame_type
                        {
                            let _ = tx.send(frame.payload);
                        }
                    }
                }
                FrameType::Data => {
                    let Some(st) = reader_inner
                        .streams
                        .get(&frame.stream_id)
                        .map(|r| r.clone())
                    else {
                        continue;
                    };
                    let len = frame.payload.len();
                    let mut cur = st.recv_allowance.load(Ordering::Acquire);
                    let ok_window = loop {
                        let Some(next) = cur.checked_sub(len) else {
                            break false;
                        };
                        match st.recv_allowance.compare_exchange_weak(
                            cur,
                            next,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => break true,
                            Err(actual) => cur = actual,
                        }
                    };
                    if !ok_window {
                        reader_inner.streams.remove(&frame.stream_id);
                        let _ = st
                            .inbound_tx
                            .send(InboundEvent::Reset("flow control window exceeded".into()));
                        let _ = reader_inner.out_tx.try_send(RawFrame {
                            frame_type: FrameType::Reset,
                            stream_id: frame.stream_id,
                            payload: Bytes::from_static(b"flow control window exceeded"),
                        });
                        continue;
                    }
                    let _ = st.inbound_tx.send(InboundEvent::Data(frame.payload));
                }
                FrameType::Fin => {
                    if let Some(st) = reader_inner.streams.get(&frame.stream_id) {
                        st.peer_fin.store(true, Ordering::Release);
                        let _ = st.inbound_tx.send(InboundEvent::Fin);
                    }
                }
                FrameType::Reset => {
                    if let Some((_, st)) = reader_inner.streams.remove(&frame.stream_id) {
                        let msg = String::from_utf8_lossy(&frame.payload).to_string();
                        *st.reset_reason.lock() = Some(msg.clone());
                        st.peer_reset.store(true, Ordering::Release);
                        st.window_notify.notify_waiters();
                        let _ = st.head_tx.lock().take();
                        let _ = st.inbound_tx.send(InboundEvent::Reset(msg));
                    }
                }
                FrameType::WindowUpdate => {
                    if frame.payload.len() == 4
                        && let Some(st) = reader_inner.streams.get(&frame.stream_id)
                    {
                        let inc =
                            u32::from_be_bytes(frame.payload[..4].try_into().unwrap()) as usize;
                        st.send_window.fetch_add(inc, Ordering::AcqRel);
                        st.window_notify.notify_waiters();
                    }
                }
            }
        }
        teardown_mux(&reader_inner);
    });

    (MuxHandle { inner }, req_rx, ctrl_rx)
}

fn register_inbound_stream(
    inner: &Arc<MuxInner>,
    stream_id: u32,
) -> (MuxStreamWriter, MuxStreamReader) {
    let (in_tx, in_rx) = mpsc::unbounded_channel();
    let state = Arc::new(StreamState::new(None, in_tx));
    inner.streams.insert(stream_id, state.clone());
    let writer = MuxStreamWriter {
        stream_id,
        inner: inner.clone(),
        state: state.clone(),
        finished: false,
    };
    let reader = MuxStreamReader {
        stream_id,
        inner: inner.clone(),
        state,
        rx: in_rx,
        unacked_consumed: 0,
        eof: false,
    };
    (writer, reader)
}

fn teardown_mux(inner: &Arc<MuxInner>) {
    if inner.closed.swap(true, Ordering::AcqRel) {
        return;
    }
    inner.close_notify.notify_waiters();
    let keys: Vec<u32> = inner.streams.iter().map(|e| *e.key()).collect();
    for k in keys {
        if let Some((_, st)) = inner.streams.remove(&k) {
            st.peer_reset.store(true, Ordering::Release);
            st.window_notify.notify_waiters();
            let _ = st.head_tx.lock().take();
        }
    }
}
