use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio_socks::tcp::Socks5Stream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const MAGIC: &[u8; 4] = b"WGB1";
const MAX_UDP_PAYLOAD: usize = 65_507;
const QUEUE_CAPACITY: usize = 256;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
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
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen_tcp: SocketAddr,
    pub wg_udp: SocketAddr,
}

fn configure_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let ka = TcpKeepalive::new()
        .with_time(Duration::from_secs(20))
        .with_interval(Duration::from_secs(10));
    let _ = SockRef::from(stream).set_tcp_keepalive(&ka);
}

async fn write_frame<W: AsyncWriteExt + Unpin>(
    wr: &mut W,
    frame_buf: &mut Vec<u8>,
    payload: &[u8],
) -> Result<()> {
    let len = u16::try_from(payload.len()).context("UDP datagram exceeds u16 length")?;
    frame_buf.clear();
    frame_buf.extend_from_slice(&len.to_be_bytes());
    frame_buf.extend_from_slice(payload);
    wr.write_all(frame_buf)
        .await
        .context("failed writing framed packet to TCP")?;
    Ok(())
}

async fn run_tcp_writer<W: AsyncWriteExt + Unpin>(
    mut wr: W,
    mut rx: mpsc::Receiver<Bytes>,
    cancel: CancellationToken,
) -> Result<()> {
    let mut frame_buf = Vec::with_capacity(2048);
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
                write_frame(&mut wr, &mut frame_buf, &pkt).await?;
                keepalive.reset();
            }
            _ = keepalive.tick() => {
                wr.write_all(&0u16.to_be_bytes())
                    .await
                    .context("failed writing keepalive frame")?;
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
        "bt-wg-bridge client listening"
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
        let session_started = Instant::now();
        info!(remote = %cfg.remote, socks5 = ?cfg.socks5, "bridge TCP tunnel established");

        let (mut rd, mut wr) = stream.into_split();
        if let Err(e) = wr.write_all(MAGIC).await {
            warn!(error = %e, "failed writing bridge magic header");
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(BACKOFF_MAX);
            continue;
        }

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

        if session_started.elapsed() >= STABLE_SESSION_RESET {
            backoff = BACKOFF_INITIAL;
        }
        match session_res {
            Ok(()) => warn!(
                uptime_sec = session_started.elapsed().as_secs(),
                backoff_ms = backoff.as_millis() as u64,
                "bridge TCP tunnel closed; reconnecting"
            ),
            Err(e) => warn!(
                uptime_sec = session_started.elapsed().as_secs(),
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
        "bt-wg-bridge server listening"
    );
    run_server_bound(listener, cfg.wg_udp, cancel).await
}

pub async fn run_server_bound(
    listener: TcpListener,
    wg_udp: SocketAddr,
    cancel: CancellationToken,
) -> Result<()> {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                info!("bt-wg-bridge server stopping");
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
                let conn_cancel = cancel.child_token();
                tokio::spawn(async move {
                    if let Err(e) = handle_server_conn(stream, peer, wg_udp, conn_cancel).await {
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
    cancel: CancellationToken,
) -> Result<()> {
    configure_tcp(&stream);
    let (mut rd, wr) = stream.into_split();

    let mut magic = [0u8; 4];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, rd.read_exact(&mut magic))
        .await
        .context("magic header read timed out")?
        .context("magic header read failed")?;
    if &magic != MAGIC {
        bail!("invalid bridge magic header from {peer}");
    }

    // Bind a dedicated ephemeral loopback UDP socket per TCP session so kernel WireGuard
    // seamlessly roams the peer endpoint to the newest session on the first valid packet.
    let bind_addr = match wg_udp {
        SocketAddr::V4(_) => SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        SocketAddr::V6(_) => SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
    };
    let udp = Arc::new(
        UdpSocket::bind(bind_addr)
            .await
            .context("failed binding ephemeral loopback UDP socket")?,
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
    use super::*;

    #[tokio::test]
    async fn roundtrips_datagrams_and_survives_reconnect() {
        let global_cancel = CancellationToken::new();

        // 1. Mock legacy-hub wg0 UDP echo endpoint.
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
        let srv1 = tokio::spawn(run_server_bound(srv_listener, mock_wg_addr, srv1_cancel.clone()));

        // 3. Start bridge client bound to an ephemeral local UDP port.
        let cli_udp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let cli_udp_addr = cli_udp.local_addr().unwrap();
        let cli_cfg = ClientConfig {
            listen_udp: cli_udp_addr,
            remote: srv_addr.to_string(),
            socks5: None,
        };
        let cli_task = tokio::spawn(run_client_bound(cli_udp, cli_cfg, global_cancel.clone()));

        // Give the client a brief moment to connect.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // 4. Mock home wg0 socket sends 20 x 1420-byte datagrams and checks exact echo.
        let home_wg = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        home_wg.connect(cli_udp_addr).await.unwrap();

        let mut recv_buf = vec![0u8; 2048];
        for i in 0u8..20 {
            let payload: Vec<u8> = (0..1420).map(|j| (j as u8).wrapping_add(i)).collect();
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
        let probe: Vec<u8> = (0..1420).map(|j| ((j * 7 + 3) % 251) as u8).collect();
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
        assert!(recovered, "client failed to reconnect and relay after server restart");

        global_cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), cli_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), srv2).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), echo_task).await;
    }
}
