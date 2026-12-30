use std::fs::File;
use std::io::Read;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{Semaphore, mpsc};
use tokio_socks::tcp::Socks5Stream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const MAGIC_V1: &[u8; 4] = b"WGB1";
const MAGIC_V2: &[u8; 4] = b"WGB2";
const AUTH_ACK: &[u8; 2] = b"OK";
const NONCE_LEN: usize = 32;
const MAC_LEN: usize = 32;

const MAX_UDP_PAYLOAD: usize = 65_507;
const QUEUE_CAPACITY: usize = 256;
pub const BATCH_MAX_BYTES: usize = 16 * 1024;
pub const DEFAULT_MAX_CONNS: usize = 16;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(15);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const IDLE_READ_TIMEOUT: Duration = Duration::from_secs(45);
const BACKOFF_INITIAL: Duration = Duration::from_millis(250);
const BACKOFF_MAX: Duration = Duration::from_secs(5);
const STABLE_SESSION_RESET: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub listen_udp: SocketAddr,
    pub remote: String,
    pub socks5: Option<SocketAddr>,
    pub token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen_tcp: SocketAddr,
    pub wg_udp: SocketAddr,
    pub max_conns: usize,
    pub token: Option<String>,
}

// ---------------------------------------------------------------------------
// Minimal FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 (zero external deps)
// ---------------------------------------------------------------------------

const K256: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_len: u64,
}

impl Sha256 {
    fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_len: 0,
        }
    }

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for (i, chunk) in block.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K256[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            if data.len() < need {
                self.buf[self.buf_len..self.buf_len + data.len()].copy_from_slice(data);
                self.buf_len += data.len();
                return;
            }
            self.buf[self.buf_len..64].copy_from_slice(&data[..need]);
            Self::compress(&mut self.state, &self.buf);
            self.buf_len = 0;
            data = &data[need..];
        }
        let mut chunks = data.chunks_exact(64);
        for chunk in &mut chunks {
            let block: &[u8; 64] = chunk.try_into().expect("64-byte chunk");
            Self::compress(&mut self.state, block);
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            self.buf[..rem.len()].copy_from_slice(rem);
            self.buf_len = rem.len();
        }
    }

    fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_len.wrapping_mul(8);
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            Self::compress(&mut self.state, &self.buf);
            self.buf_len = 0;
        }
        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&bit_len.to_be_bytes());
        Self::compress(&mut self.state, &self.buf);

        let mut out = [0u8; 32];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize()
}

fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; MAC_LEN] {
    let mut key_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(&ipad);
    for part in parts {
        inner.update(part);
    }
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(&opad);
    outer.update(&inner_digest);
    outer.finalize()
}

fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= std::hint::black_box(a[i] ^ b[i]);
    }
    std::hint::black_box(diff) == 0
}

fn random_nonce() -> Result<[u8; NONCE_LEN]> {
    let mut nonce = [0u8; NONCE_LEN];
    let mut f = File::open("/dev/urandom").context("failed to open /dev/urandom for WGB2 nonce")?;
    f.read_exact(&mut nonce)
        .context("failed reading random WGB2 nonce from /dev/urandom")?;
    Ok(nonce)
}

// ---------------------------------------------------------------------------
// Framing, Socket Setup & Handshake
// ---------------------------------------------------------------------------

fn configure_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let ka = TcpKeepalive::new()
        .with_time(Duration::from_secs(20))
        .with_interval(Duration::from_secs(10));
    let _ = SockRef::from(stream).set_tcp_keepalive(&ka);
}

/// Select the ephemeral local UDP bind address used by server sessions to talk to `wg_udp`.
/// Loopback targets stay strictly isolated on `127.0.0.1:0` / `[::1]:0`; non-loopback targets
/// bind `0.0.0.0:0` / `[::]:0` so `UdpSocket::connect(wg_udp)` succeeds without `EINVAL`.
pub fn ephemeral_udp_bind_addr(wg_udp: SocketAddr) -> SocketAddr {
    match wg_udp {
        SocketAddr::V4(v4) if v4.ip().is_loopback() => SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        SocketAddr::V4(_) => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(v6) if v6.ip().is_loopback() => SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
        SocketAddr::V6(_) => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    }
}

async fn write_all_timeout<W: AsyncWriteExt + Unpin>(
    wr: &mut W,
    buf: &[u8],
    what: &'static str,
) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, wr.write_all(buf))
        .await
        .with_context(|| format!("{what} timed out ({}s)", WRITE_TIMEOUT.as_secs()))?
        .with_context(|| format!("{what} failed"))?;
    Ok(())
}

/// Append a single `[u16 BE len][payload]` frame onto `frame_buf` without clearing existing bytes.
pub fn append_frame_to_buf(frame_buf: &mut Vec<u8>, payload: &[u8]) -> Result<()> {
    let len = u16::try_from(payload.len()).context("UDP datagram exceeds u16 length")?;
    frame_buf.extend_from_slice(&len.to_be_bytes());
    frame_buf.extend_from_slice(payload);
    Ok(())
}

/// Populate `frame_buf` with `first` plus any immediately queued datagrams in `rx` until
/// `frame_buf.len() >= max_batch_bytes` or `rx` has no more ready items. Returns frame count.
pub fn build_frame_batch(
    frame_buf: &mut Vec<u8>,
    first: &[u8],
    rx: &mut mpsc::Receiver<Bytes>,
    max_batch_bytes: usize,
) -> Result<usize> {
    frame_buf.clear();
    append_frame_to_buf(frame_buf, first)?;
    let mut frames = 1usize;
    while frame_buf.len() < max_batch_bytes {
        match rx.try_recv() {
            Ok(pkt) => {
                append_frame_to_buf(frame_buf, &pkt)?;
                frames += 1;
            }
            Err(_) => break,
        }
    }
    Ok(frames)
}

async fn run_tcp_writer<W: AsyncWriteExt + Unpin>(
    mut wr: W,
    mut rx: mpsc::Receiver<Bytes>,
    cancel: CancellationToken,
) -> Result<()> {
    let mut frame_buf = Vec::with_capacity(BATCH_MAX_BYTES + 2048);
    let mut keepalive = tokio::time::interval(KEEPALIVE_INTERVAL);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume immediate first tick so first heartbeat waits KEEPALIVE_INTERVAL.
    keepalive.tick().await;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            maybe_pkt = rx.recv() => {
                let Some(pkt) = maybe_pkt else {
                    return Ok(());
                };
                build_frame_batch(&mut frame_buf, &pkt, &mut rx, BATCH_MAX_BYTES)?;
                write_all_timeout(&mut wr, &frame_buf, "TCP frame batch write").await?;
                if frame_buf.capacity() > 64 * 1024 {
                    frame_buf.clear();
                    frame_buf.shrink_to(BATCH_MAX_BYTES + 2048);
                }
                keepalive.reset();
            }
            _ = keepalive.tick() => {
                write_all_timeout(&mut wr, &0u16.to_be_bytes(), "TCP keepalive frame write").await?;
            }
        }
    }
}

async fn read_next_frame<R: AsyncReadExt + Unpin>(
    rd: &mut R,
    buf: &mut [u8],
) -> Result<Option<usize>> {
    let mut hdr = [0u8; 2];
    match tokio::time::timeout(IDLE_READ_TIMEOUT, rd.read_exact(&mut hdr)).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Ok(Err(e)) => return Err(e).context("TCP frame header read failed"),
        Err(_) => bail!(
            "TCP bridge idle read timeout ({}s)",
            IDLE_READ_TIMEOUT.as_secs()
        ),
    }

    let len = u16::from_be_bytes(hdr) as usize;
    if len == 0 {
        return Ok(Some(0));
    }
    if len > MAX_UDP_PAYLOAD || len > buf.len() {
        bail!("invalid bridge frame length {len}");
    }

    match tokio::time::timeout(IDLE_READ_TIMEOUT, rd.read_exact(&mut buf[..len])).await {
        Ok(Ok(_)) => Ok(Some(len)),
        Ok(Err(e)) => Err(e).context("TCP frame payload read failed"),
        Err(_) => bail!("TCP frame payload read timed out"),
    }
}

async fn client_handshake<R, W>(rd: &mut R, wr: &mut W, token: Option<&str>) -> Result<()>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let Some(tok) = token.filter(|s| !s.is_empty()) else {
        return write_all_timeout(wr, MAGIC_V1, "WGB1 magic header write").await;
    };

    let client_nonce = random_nonce()?;
    let mut hello = [0u8; 4 + NONCE_LEN];
    hello[..4].copy_from_slice(MAGIC_V2);
    hello[4..].copy_from_slice(&client_nonce);
    write_all_timeout(wr, &hello, "WGB2 client hello write").await?;

    let mut srv_reply = [0u8; NONCE_LEN + MAC_LEN];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, rd.read_exact(&mut srv_reply))
        .await
        .context("WGB2 server challenge read timed out")?
        .context("WGB2 server challenge read failed (check server --token)")?;

    let server_nonce: &[u8; NONCE_LEN] = srv_reply[..NONCE_LEN].try_into().expect("nonce slice");
    let server_mac: &[u8; MAC_LEN] = srv_reply[NONCE_LEN..].try_into().expect("mac slice");
    let expected_srv_mac = hmac_sha256(
        tok.as_bytes(),
        &[b"WGB2-server", &client_nonce, server_nonce],
    );
    if !ct_eq_32(server_mac, &expected_srv_mac) {
        bail!("WGB2 server mutual authentication failed (mismatched --token)");
    }

    let client_mac = hmac_sha256(
        tok.as_bytes(),
        &[b"WGB2-client", &client_nonce, server_nonce],
    );
    write_all_timeout(wr, &client_mac, "WGB2 client auth tag write").await?;

    let mut ack = [0u8; 2];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, rd.read_exact(&mut ack))
        .await
        .context("WGB2 server auth ack timed out")?
        .context("WGB2 server rejected client authentication")?;
    if &ack != AUTH_ACK {
        bail!("invalid WGB2 server auth ack");
    }
    Ok(())
}

async fn server_handshake<R, W>(
    rd: &mut R,
    wr: &mut W,
    peer: SocketAddr,
    token: Option<&str>,
) -> Result<()>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let mut magic = [0u8; 4];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, rd.read_exact(&mut magic))
        .await
        .context("magic header read timed out")?
        .context("magic header read failed")?;

    let tok_opt = token.filter(|s| !s.is_empty());
    match (tok_opt, &magic) {
        (None, m) if m == MAGIC_V1 => Ok(()),
        (None, m) if m == MAGIC_V2 => {
            bail!("client {peer} sent WGB2 token handshake, but server has no --token configured")
        }
        (Some(_), m) if m == MAGIC_V1 => {
            bail!("rejected unauthenticated WGB1 client {peer} (server requires --token)")
        }
        (Some(tok), m) if m == MAGIC_V2 => {
            let mut client_nonce = [0u8; NONCE_LEN];
            tokio::time::timeout(HANDSHAKE_TIMEOUT, rd.read_exact(&mut client_nonce))
                .await
                .context("WGB2 client nonce read timed out")?
                .context("WGB2 client nonce read failed")?;

            let server_nonce = random_nonce()?;
            let server_mac = hmac_sha256(
                tok.as_bytes(),
                &[b"WGB2-server", &client_nonce, &server_nonce],
            );
            let mut challenge = [0u8; NONCE_LEN + MAC_LEN];
            challenge[..NONCE_LEN].copy_from_slice(&server_nonce);
            challenge[NONCE_LEN..].copy_from_slice(&server_mac);
            write_all_timeout(wr, &challenge, "WGB2 server challenge write").await?;

            let mut client_mac = [0u8; MAC_LEN];
            tokio::time::timeout(HANDSHAKE_TIMEOUT, rd.read_exact(&mut client_mac))
                .await
                .context("WGB2 client auth tag read timed out")?
                .context("WGB2 client auth tag read failed")?;

            let expected_cli_mac = hmac_sha256(
                tok.as_bytes(),
                &[b"WGB2-client", &client_nonce, &server_nonce],
            );
            if !ct_eq_32(&client_mac, &expected_cli_mac) {
                bail!("invalid WGB2 authentication token from {peer}");
            }

            write_all_timeout(wr, AUTH_ACK, "WGB2 server auth ack write").await?;
            Ok(())
        }
        _ => bail!("invalid bridge magic header from {peer}"),
    }
}

// ---------------------------------------------------------------------------
// Client & Server Runtime Loops
// ---------------------------------------------------------------------------

pub async fn run_client(cfg: ClientConfig, cancel: CancellationToken) -> Result<()> {
    let udp = Arc::new(
        UdpSocket::bind(cfg.listen_udp)
            .await
            .with_context(|| format!("failed to bind local UDP {}", cfg.listen_udp))?,
    );
    info!(
        listen_udp = %udp.local_addr()?,
        remote = %cfg.remote,
        socks5 = ?cfg.socks5,
        auth = cfg.token.as_deref().is_some_and(|s| !s.is_empty()),
        "syphon-wg-bridge client listening"
    );
    run_client_bound(udp, cfg, cancel).await
}

pub async fn run_client_bound(
    udp: Arc<UdpSocket>,
    cfg: ClientConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let peer_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let tx_slot: Arc<Mutex<Option<mpsc::Sender<Bytes>>>> = Arc::new(Mutex::new(None));

    // Keep local UDP socket continuously drained across TCP reconnects so WireGuard's
    // ephemeral source port is tracked seamlessly and never stalls.
    let udp_in = udp.clone();
    let peer_in = peer_addr.clone();
    let tx_in = tx_slot.clone();
    let cancel_in = cancel.clone();
    let udp_reader = tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_UDP_PAYLOAD];
        let mut dropped = 0u64;
        loop {
            tokio::select! {
                _ = cancel_in.cancelled() => break,
                res = udp_in.recv_from(&mut buf) => {
                    let (n, src) = match res {
                        Ok(v) => v,
                        Err(e) => {
                            warn!(error = %e, "local UDP recv error");
                            continue;
                        }
                    };
                    if n == 0 {
                        continue;
                    }
                    {
                        let mut guard = peer_in.lock().expect("peer_addr mutex poisoned");
                        if *guard != Some(src) {
                            debug!(wg_peer = %src, "updated local WireGuard UDP peer address");
                            *guard = Some(src);
                        }
                    }
                    let maybe_tx = tx_in.lock().expect("tx_slot mutex poisoned").clone();
                    if let Some(tx) = maybe_tx {
                        let pkt = Bytes::copy_from_slice(&buf[..n]);
                        if tx.try_send(pkt).is_err() {
                            dropped = dropped.saturating_add(1);
                            if dropped == 1 || dropped.is_multiple_of(128) {
                                debug!(dropped, "dropped UDP datagram (TCP bridge send queue full)");
                            }
                        }
                    }
                }
            }
        }
    });

    let mut backoff = BACKOFF_INITIAL;

    while !cancel.is_cancelled() {
        let connect_res = connect_upstream(&cfg).await;
        let stream = match connect_res {
            Ok(s) => s,
            Err(e) => {
                warn!(
                    remote = %cfg.remote,
                    socks5 = ?cfg.socks5,
                    backoff_ms = backoff.as_millis() as u64,
                    error = %e,
                    "bridge upstream connect failed; retrying"
                );
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(BACKOFF_MAX);
                continue;
            }
        };

        configure_tcp(&stream);
        let (mut rd, mut wr) = stream.into_split();
        if let Err(e) = client_handshake(&mut rd, &mut wr, cfg.token.as_deref()).await {
            warn!(
                remote = %cfg.remote,
                backoff_ms = backoff.as_millis() as u64,
                error = %e,
                "bridge handshake failed; retrying"
            );
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(BACKOFF_MAX);
            continue;
        }

        let session_started = Instant::now();
        info!(remote = %cfg.remote, socks5 = ?cfg.socks5, "bridge TCP tunnel established");

        let (tx, rx) = mpsc::channel::<Bytes>(QUEUE_CAPACITY);
        *tx_slot.lock().expect("tx_slot mutex poisoned") = Some(tx);

        let writer_cancel = cancel.child_token();
        let reader_cancel = writer_cancel.clone();
        let udp_out = udp.clone();
        let peer_out = peer_addr.clone();

        let writer_fut = run_tcp_writer(wr, rx, writer_cancel.clone());
        let reader_fut = async move {
            let mut buf = vec![0u8; MAX_UDP_PAYLOAD];
            loop {
                tokio::select! {
                    _ = reader_cancel.cancelled() => return Ok(()),
                    res = read_next_frame(&mut rd, &mut buf) => {
                        match res? {
                            None => return Ok(()),
                            Some(0) => continue,
                            Some(len) => {
                                let dst = *peer_out.lock().expect("peer_addr mutex poisoned");
                                if let Some(addr) = dst
                                    && let Err(e) = udp_out.send_to(&buf[..len], addr).await
                                {
                                    debug!(error = %e, dst = %addr, "local UDP send_to failed");
                                }
                            }
                        }
                    }
                }
            }
        };

        let session_res: Result<()> = tokio::select! {
            r = writer_fut => r,
            r = reader_fut => r,
            _ = cancel.cancelled() => Ok(()),
        };
        writer_cancel.cancel();
        *tx_slot.lock().expect("tx_slot mutex poisoned") = None;

        if cancel.is_cancelled() {
            break;
        }

        let elapsed = session_started.elapsed();
        if elapsed >= STABLE_SESSION_RESET {
            backoff = BACKOFF_INITIAL;
            match session_res {
                Ok(()) => warn!(
                    uptime_sec = elapsed.as_secs(),
                    "bridge TCP tunnel closed after stable session; reconnecting immediately"
                ),
                Err(e) => warn!(
                    uptime_sec = elapsed.as_secs(),
                    error = %e,
                    "bridge TCP tunnel dropped after stable session; reconnecting immediately"
                ),
            }
            continue;
        }

        match session_res {
            Ok(()) => warn!(
                uptime_sec = elapsed.as_secs(),
                backoff_ms = backoff.as_millis() as u64,
                "bridge TCP tunnel closed; reconnecting"
            ),
            Err(e) => warn!(
                uptime_sec = elapsed.as_secs(),
                backoff_ms = backoff.as_millis() as u64,
                error = %e,
                "bridge TCP tunnel dropped; reconnecting"
            ),
        }

        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }

    udp_reader.abort();
    let _ = udp_reader.await;
    Ok(())
}

async fn connect_upstream(cfg: &ClientConfig) -> Result<TcpStream> {
    if let Some(proxy_addr) = cfg.socks5 {
        let stream = tokio::time::timeout(
            CONNECT_TIMEOUT,
            Socks5Stream::connect(proxy_addr, cfg.remote.as_str()),
        )
        .await
        .with_context(|| format!("SOCKS5 connect via {proxy_addr} timed out"))?
        .with_context(|| format!("SOCKS5 connect via {proxy_addr} to {} failed", cfg.remote))?;
        Ok(stream.into_inner())
    } else {
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&cfg.remote))
            .await
            .with_context(|| format!("direct TCP connect to {} timed out", cfg.remote))?
            .with_context(|| format!("direct TCP connect to {} failed", cfg.remote))?;
        Ok(stream)
    }
}

pub async fn run_server(cfg: ServerConfig, cancel: CancellationToken) -> Result<()> {
    let listener = TcpListener::bind(cfg.listen_tcp)
        .await
        .with_context(|| format!("failed to bind server TCP {}", cfg.listen_tcp))?;
    info!(
        listen_tcp = %listener.local_addr()?,
        wg_udp = %cfg.wg_udp,
        max_conns = cfg.max_conns.max(1),
        auth = cfg.token.as_deref().is_some_and(|s| !s.is_empty()),
        "syphon-wg-bridge server listening"
    );
    run_server_bound_with_opts(listener, cfg, cancel).await
}

pub async fn run_server_bound(
    listener: TcpListener,
    wg_udp: SocketAddr,
    cancel: CancellationToken,
) -> Result<()> {
    let listen_tcp = listener
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
    run_server_bound_with_opts(
        listener,
        ServerConfig {
            listen_tcp,
            wg_udp,
            max_conns: DEFAULT_MAX_CONNS,
            token: None,
        },
        cancel,
    )
    .await
}

pub async fn run_server_bound_with_opts(
    listener: TcpListener,
    cfg: ServerConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let max_conns = cfg.max_conns.max(1);
    let sem = Arc::new(Semaphore::new(max_conns));
    let token: Option<Arc<str>> = cfg
        .token
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(Arc::from);
    let wg_udp = cfg.wg_udp;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                info!("syphon-wg-bridge server stopping");
                return Ok(());
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(v) => v,
                    Err(e) => {
                        warn!(error = %e, "TCP accept error");
                        continue;
                    }
                };
                let Ok(permit) = sem.clone().try_acquire_owned() else {
                    warn!(
                        peer = %peer,
                        max_conns,
                        "rejecting TCP bridge connection: max_conns limit reached"
                    );
                    drop(stream);
                    continue;
                };
                let conn_cancel = cancel.child_token();
                let conn_token = token.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(e) =
                        handle_server_conn(stream, peer, wg_udp, conn_token.as_deref(), conn_cancel)
                            .await
                    {
                        warn!(peer = %peer, error = %e, "bridge server connection ended");
                    } else {
                        info!(peer = %peer, "bridge server connection closed cleanly");
                    }
                });
            }
        }
    }
}

async fn handle_server_conn(
    stream: TcpStream,
    peer: SocketAddr,
    wg_udp: SocketAddr,
    token: Option<&str>,
    cancel: CancellationToken,
) -> Result<()> {
    configure_tcp(&stream);
    let (mut rd, mut wr) = stream.into_split();

    server_handshake(&mut rd, &mut wr, peer, token).await?;

    // Bind a dedicated ephemeral UDP socket per authenticated TCP session so kernel WireGuard
    // seamlessly roams the peer endpoint to the newest session on the first valid packet.
    let bind_addr = ephemeral_udp_bind_addr(wg_udp);
    let udp = Arc::new(
        UdpSocket::bind(bind_addr)
            .await
            .with_context(|| format!("failed binding ephemeral UDP socket on {bind_addr}"))?,
    );
    udp.connect(wg_udp)
        .await
        .with_context(|| format!("failed connecting ephemeral UDP socket to {wg_udp}"))?;
    let local_udp = udp.local_addr()?;
    info!(peer = %peer, local_udp = %local_udp, wg_udp = %wg_udp, "bridge session active");

    let (tx, rx) = mpsc::channel::<Bytes>(QUEUE_CAPACITY);
    let udp_reader_sock = udp.clone();
    let udp_reader_cancel = cancel.child_token();
    let udp_reader = tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_UDP_PAYLOAD];
        let mut dropped = 0u64;
        loop {
            tokio::select! {
                _ = udp_reader_cancel.cancelled() => break,
                res = udp_reader_sock.recv(&mut buf) => {
                    let n = match res {
                        Ok(n) if n > 0 => n,
                        Ok(_) => continue,
                        Err(e) => {
                            debug!(error = %e, "server UDP recv error");
                            continue;
                        }
                    };
                    if tx.try_send(Bytes::copy_from_slice(&buf[..n])).is_err() {
                        dropped = dropped.saturating_add(1);
                        if dropped == 1 || dropped.is_multiple_of(128) {
                            debug!(dropped, "dropped server UDP datagram (TCP send queue full)");
                        }
                    }
                }
            }
        }
    });

    let writer_fut = run_tcp_writer(wr, rx, cancel.clone());
    let reader_cancel = cancel.clone();
    let udp_out = udp.clone();
    let reader_fut = async move {
        let mut buf = vec![0u8; MAX_UDP_PAYLOAD];
        loop {
            tokio::select! {
                _ = reader_cancel.cancelled() => return Ok(()),
                res = read_next_frame(&mut rd, &mut buf) => {
                    match res? {
                        None => return Ok(()),
                        Some(0) => continue,
                        Some(len) => {
                            if let Err(e) = udp_out.send(&buf[..len]).await {
                                debug!(error = %e, "server UDP send to wg0 failed");
                            }
                        }
                    }
                }
            }
        }
    };

    let res = tokio::select! {
        r = writer_fut => r,
        r = reader_fut => r,
        _ = cancel.cancelled() => Ok(()),
    };
    udp_reader.abort();
    let _ = udp_reader.await;
    res
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn hex_encode(bytes: &[u8]) -> String {
        let mut s = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            use std::fmt::Write as _;
            let _ = write!(&mut s, "{b:02x}");
        }
        s
    }

    #[test]
    fn sha256_and_hmac_match_nist_and_rfc4231_vectors() {
        assert_eq!(
            hex_encode(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex_encode(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            hex_encode(&sha256(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
        // RFC 4231 Test Case 2
        let mac = hmac_sha256(b"Jefe", &[b"what do ya ", b"want for nothing?"]);
        assert_eq!(
            hex_encode(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn selects_loopback_or_unspecified_ephemeral_udp_bind_addr() {
        assert_eq!(
            ephemeral_udp_bind_addr("127.0.0.1:51820".parse().unwrap()),
            "127.0.0.1:0".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            ephemeral_udp_bind_addr("127.0.1.5:51820".parse().unwrap()),
            "127.0.0.1:0".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            ephemeral_udp_bind_addr("10.99.0.2:51820".parse().unwrap()),
            "0.0.0.0:0".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            ephemeral_udp_bind_addr("[::1]:51820".parse().unwrap()),
            "[::1]:0".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            ephemeral_udp_bind_addr("[fd00::2]:51820".parse().unwrap()),
            "[::]:0".parse::<SocketAddr>().unwrap()
        );
    }

    #[tokio::test]
    async fn batch_framing_coalesces_up_to_cap_and_decodes_exact_frames() {
        let (tx, mut rx) = mpsc::channel::<Bytes>(64);
        let payloads: Vec<Bytes> = (0u8..20).map(|i| Bytes::from(vec![i; 1350])).collect();
        for p in &payloads[1..] {
            tx.try_send(p.clone()).unwrap();
        }

        let mut frame_buf = Vec::new();
        let batched1 =
            build_frame_batch(&mut frame_buf, &payloads[0], &mut rx, BATCH_MAX_BYTES).unwrap();
        // 12 * (2 + 1350) = 16,224 >= 16,384? No: 12 * 1352 = 16,224 < 16,384; 13 * 1352 = 17,576 >= 16,384!
        assert_eq!(batched1, 13);
        assert_eq!(frame_buf.len(), 13 * 1352);

        // Remaining 7 queued items come out in the second batch cleanly.
        let next_first = rx.try_recv().unwrap();
        let mut frame_buf2 = Vec::new();
        let batched2 =
            build_frame_batch(&mut frame_buf2, &next_first, &mut rx, BATCH_MAX_BYTES).unwrap();
        assert_eq!(batched2, 7);
        assert!(rx.try_recv().is_err());

        // Decode concatenated stream with read_next_frame to confirm framing integrity.
        let mut combined = frame_buf;
        combined.extend_from_slice(&frame_buf2);
        let mut cursor = Cursor::new(combined);
        let mut out_buf = vec![0u8; 2048];
        for expected in &payloads {
            let n = read_next_frame(&mut cursor, &mut out_buf)
                .await
                .unwrap()
                .expect("expected frame");
            assert_eq!(&out_buf[..n], expected.as_ref());
        }
        assert_eq!(
            read_next_frame(&mut cursor, &mut out_buf).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn roundtrips_datagrams_and_survives_reconnect() {
        let global_cancel = CancellationToken::new();

        // 1. Mock hub wg0 UDP echo endpoint.
        let mock_wg = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let mock_wg_addr = mock_wg.local_addr().unwrap();
        let echo_sock = mock_wg.clone();
        let echo_cancel = global_cancel.child_token();
        let echo_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            loop {
                tokio::select! {
                    _ = echo_cancel.cancelled() => break,
                    res = echo_sock.recv_from(&mut buf) => {
                        let (n, src) = res.unwrap();
                        echo_sock.send_to(&buf[..n], src).await.unwrap();
                    }
                }
            }
        });

        // 2. Start bridge server on an ephemeral port.
        let srv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv_listener.local_addr().unwrap();
        let srv1_cancel = global_cancel.child_token();
        let srv1 = tokio::spawn(run_server_bound(
            srv_listener,
            mock_wg_addr,
            srv1_cancel.clone(),
        ));

        // 3. Start bridge client bound to an ephemeral local UDP port.
        let cli_udp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let cli_udp_addr = cli_udp.local_addr().unwrap();
        let cli_cfg = ClientConfig {
            listen_udp: cli_udp_addr,
            remote: srv_addr.to_string(),
            socks5: None,
            token: None,
        };
        let cli_task = tokio::spawn(run_client_bound(cli_udp, cli_cfg, global_cancel.clone()));

        tokio::time::sleep(Duration::from_millis(100)).await;

        // 4. Mock home wg0 socket sends 20 x 1352-byte datagrams and checks exact echo.
        let home_wg = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        home_wg.connect(cli_udp_addr).await.unwrap();

        let mut recv_buf = vec![0u8; 2048];
        for i in 0u8..20 {
            let payload: Vec<u8> = (0..1352).map(|j| (j as u8).wrapping_add(i)).collect();
            home_wg.send(&payload).await.unwrap();
            let n = tokio::time::timeout(Duration::from_secs(3), home_wg.recv(&mut recv_buf))
                .await
                .expect("timed out waiting for echoed datagram")
                .unwrap();
            assert_eq!(&recv_buf[..n], payload.as_slice());
        }

        // 5. Simulate server/relay drop & restart on the exact same TCP address.
        srv1_cancel.cancel();
        srv1.await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let srv_listener2 = TcpListener::bind(srv_addr).await.unwrap();
        let srv2_cancel = global_cancel.child_token();
        let srv2 = tokio::spawn(run_server_bound(srv_listener2, mock_wg_addr, srv2_cancel));

        // Poll until the client reconnects and echoes a fresh datagram.
        let mut recovered = false;
        let probe: Vec<u8> = (0..1352).map(|j| ((j * 7 + 3) % 251) as u8).collect();
        for _ in 0..20 {
            home_wg.send(&probe).await.unwrap();
            if let Ok(Ok(n)) =
                tokio::time::timeout(Duration::from_millis(300), home_wg.recv(&mut recv_buf)).await
                && &recv_buf[..n] == probe.as_slice()
            {
                recovered = true;
                break;
            }
        }
        assert!(
            recovered,
            "client failed to reconnect and relay after server restart"
        );

        global_cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), cli_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), srv2).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), echo_task).await;
    }

    #[tokio::test]
    async fn token_auth_accepts_matching_and_rejects_unauthenticated_or_wrong_token() {
        let cancel = CancellationToken::new();
        let wg_hits = Arc::new(AtomicUsize::new(0));

        let mock_wg = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let mock_wg_addr = mock_wg.local_addr().unwrap();
        let echo_sock = mock_wg.clone();
        let echo_hits = wg_hits.clone();
        let echo_cancel = cancel.child_token();
        let echo_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 2048];
            loop {
                tokio::select! {
                    _ = echo_cancel.cancelled() => break,
                    res = echo_sock.recv_from(&mut buf) => {
                        let (n, src) = res.unwrap();
                        echo_hits.fetch_add(1, Ordering::SeqCst);
                        echo_sock.send_to(&buf[..n], src).await.unwrap();
                    }
                }
            }
        });

        let srv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv_listener.local_addr().unwrap();
        let srv_cfg = ServerConfig {
            listen_tcp: srv_addr,
            wg_udp: mock_wg_addr,
            max_conns: 8,
            token: Some("top-secret-fleet-key".to_string()),
        };
        let srv_task = tokio::spawn(run_server_bound_with_opts(
            srv_listener,
            srv_cfg,
            cancel.clone(),
        ));

        // 1. Unauthenticated WGB1 client must be rejected before touching wg0.
        {
            let mut raw = TcpStream::connect(srv_addr).await.unwrap();
            let (mut rd, mut wr) = raw.split();
            assert!(client_handshake(&mut rd, &mut wr, None).await.is_ok());
            // Server closes connection immediately upon seeing WGB1 when token is required.
            let mut probe = [0u8; 8];
            let n = tokio::time::timeout(Duration::from_secs(2), rd.read(&mut probe))
                .await
                .unwrap()
                .unwrap_or(0);
            assert_eq!(n, 0);
            assert_eq!(wg_hits.load(Ordering::SeqCst), 0);
        }

        // 2. Wrong WGB2 token must fail mutual handshake before touching wg0.
        {
            let mut raw = TcpStream::connect(srv_addr).await.unwrap();
            let (mut rd, mut wr) = raw.split();
            let res = client_handshake(&mut rd, &mut wr, Some("wrong-key")).await;
            assert!(res.is_err());
            assert_eq!(wg_hits.load(Ordering::SeqCst), 0);
        }

        // 3. Matching WGB2 token succeeds and relays UDP datagrams end-to-end.
        let cli_udp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let cli_udp_addr = cli_udp.local_addr().unwrap();
        let cli_task = tokio::spawn(run_client_bound(
            cli_udp,
            ClientConfig {
                listen_udp: cli_udp_addr,
                remote: srv_addr.to_string(),
                socks5: None,
                token: Some("top-secret-fleet-key".to_string()),
            },
            cancel.clone(),
        ));

        tokio::time::sleep(Duration::from_millis(80)).await;

        let home_wg = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        home_wg.connect(cli_udp_addr).await.unwrap();
        let msg = b"authenticated-wireguard-datagram";
        home_wg.send(msg).await.unwrap();
        let mut recv_buf = [0u8; 128];
        let n = tokio::time::timeout(Duration::from_secs(2), home_wg.recv(&mut recv_buf))
            .await
            .expect("authenticated echo timed out")
            .unwrap();
        assert_eq!(&recv_buf[..n], msg);
        assert_eq!(wg_hits.load(Ordering::SeqCst), 1);

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), cli_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), srv_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), echo_task).await;
    }

    #[tokio::test]
    async fn server_enforces_max_conns_cap() {
        let cancel = CancellationToken::new();
        let mock_wg = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_wg_addr = mock_wg.local_addr().unwrap();

        let srv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv_listener.local_addr().unwrap();
        let srv_task = tokio::spawn(run_server_bound_with_opts(
            srv_listener,
            ServerConfig {
                listen_tcp: srv_addr,
                wg_udp: mock_wg_addr,
                max_conns: 2,
                token: None,
            },
            cancel.clone(),
        ));

        // Open 2 active sessions holding the 2 permits.
        let mut c1 = TcpStream::connect(srv_addr).await.unwrap();
        c1.write_all(MAGIC_V1).await.unwrap();
        let mut c2 = TcpStream::connect(srv_addr).await.unwrap();
        c2.write_all(MAGIC_V1).await.unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;

        // 3rd connection must be rejected immediately (EOF / reset).
        let mut c3 = TcpStream::connect(srv_addr).await.unwrap();
        let _ = c3.write_all(MAGIC_V1).await;
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(2), c3.read(&mut buf))
            .await
            .expect("3rd connection was not dropped promptly")
            .unwrap_or(0);
        assert_eq!(n, 0);

        // Drop c1 -> permit released -> new connection succeeds!
        drop(c1);
        tokio::time::sleep(Duration::from_millis(60)).await;

        let mut c4 = TcpStream::connect(srv_addr).await.unwrap();
        c4.write_all(MAGIC_V1).await.unwrap();
        let mut frame = Vec::new();
        append_frame_to_buf(&mut frame, b"slot-reclaimed").unwrap();
        c4.write_all(&frame).await.unwrap();

        let mut wg_buf = [0u8; 64];
        let (wg_n, _) =
            tokio::time::timeout(Duration::from_secs(2), mock_wg.recv_from(&mut wg_buf))
                .await
                .expect("c4 packet did not reach wg_udp after permit release")
                .unwrap();
        assert_eq!(&wg_buf[..wg_n], b"slot-reclaimed");

        drop(c2);
        drop(c4);
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), srv_task).await;
    }
}
