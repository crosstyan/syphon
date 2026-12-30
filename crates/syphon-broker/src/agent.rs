use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use futures::StreamExt;
use http_body_util::{BodyExt, Empty};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use reqwest::Client;
use rustls::pki_types::ServerName;
use syphon_common::api::{HealthResponse, StatusResponse};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tokio_socks::tcp::Socks5Stream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use url::Url;

use crate::cookie_tls;
use crate::mux::{
    FrameType, IncomingMuxRequest, MuxDuplexStream, MuxHandle, MuxStreamReader, MuxStreamWriter,
    RawFrame, spawn_mux_session, write_raw_frame,
};
use crate::protocol::{
    AgentHeartbeat, AgentHello, MuxHttpRequestHead, MuxHttpResponseHead, MuxTcpOpenAck,
    UPGRADE_MUX_PROTOCOL,
};
use crate::registry::{AsyncIo, BoxedIo, build_peer_http_client, is_hop_by_hop_header};

const BACKOFF_INITIAL: Duration = Duration::from_millis(200);
const BACKOFF_MAX: Duration = Duration::from_secs(10);
const STABLE_SESSION_THRESHOLD: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub struct AgentConfig {
    pub hub: String,
    pub name: String,
    pub local_windowd: String,
    pub cookie: Option<String>,
    pub insecure_http: bool,
    pub windowd_token: Option<String>,
    pub socks5: Option<String>,
    pub tcp_allow: HashMap<String, String>,
    pub heartbeat_interval: Duration,
}

#[derive(Debug, Clone)]
pub struct ParsedHubEndpoint {
    pub use_tls: bool,
    pub host: String,
    pub port: u16,
    pub authority: String,
}

impl ParsedHubEndpoint {
    /// Parse `--hub host:port`, `https://host:port`, or `http://host:port`.
    pub fn parse(raw: &str, default_tls: bool) -> Result<Self> {
        let trimmed = raw.trim().trim_end_matches('/');
        let normalized = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            trimmed.to_string()
        } else if default_tls {
            format!("https://{trimmed}")
        } else {
            format!("http://{trimmed}")
        };

        let parsed =
            Url::parse(&normalized).with_context(|| format!("invalid hub endpoint {raw:?}"))?;
        let use_tls = match parsed.scheme() {
            "https" => true,
            "http" => false,
            other => bail!("unsupported hub URL scheme {other:?}"),
        };
        let host = parsed
            .host_str()
            .ok_or_else(|| anyhow!("hub endpoint {raw:?} missing host"))?
            .to_string();
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| anyhow!("hub endpoint {raw:?} missing port"))?;
        let authority = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Ok(Self {
            use_tls,
            host,
            port,
            authority,
        })
    }
}

/// Open a raw TCP (or SOCKS5-tunneled TCP) connection and optionally wrap it in cookie-mTLS.
pub async fn connect_hub_transport(
    endpoint: &ParsedHubEndpoint,
    cookie: Option<&str>,
    socks5: Option<&str>,
) -> Result<BoxedIo> {
    let tcp = if let Some(proxy_raw) = socks5.map(str::trim).filter(|s| !s.is_empty()) {
        let proxy_addr = proxy_raw
            .strip_prefix("socks5h://")
            .or_else(|| proxy_raw.strip_prefix("socks5://"))
            .unwrap_or(proxy_raw);
        let s = timeout(
            CONNECT_TIMEOUT,
            Socks5Stream::connect(proxy_addr, (endpoint.host.as_str(), endpoint.port)),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "SOCKS5 connect to {} via {proxy_addr} timed out",
                endpoint.authority
            )
        })?
        .with_context(|| {
            format!(
                "SOCKS5 connect to {} via {proxy_addr} failed",
                endpoint.authority
            )
        })?
        .into_inner();
        let _ = s.set_nodelay(true);
        s
    } else {
        let s = timeout(
            CONNECT_TIMEOUT,
            TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
        )
        .await
        .map_err(|_| anyhow!("TCP connect to {} timed out", endpoint.authority))?
        .with_context(|| format!("TCP connect to {} failed", endpoint.authority))?;
        let _ = s.set_nodelay(true);
        s
    };

    if endpoint.use_tls {
        let cookie = cookie.ok_or_else(|| {
            anyhow!(
                "TLS connection to {} requires --cookie (or SYPHON_COOKIE / SYPHON_TOKEN)",
                endpoint.authority
            )
        })?;
        let tls_cfg = cookie_tls::client_config(cookie)?;
        let connector = TlsConnector::from(Arc::new(tls_cfg));
        let server_name =
            ServerName::try_from("syphon-broker.internal").expect("valid static DNS name");
        let tls_stream = timeout(CONNECT_TIMEOUT, connector.connect(server_name, tcp))
            .await
            .map_err(|_| {
                anyhow!(
                    "cookie-mTLS handshake with {} timed out",
                    endpoint.authority
                )
            })?
            .with_context(|| format!("cookie-mTLS handshake with {} failed", endpoint.authority))?;
        Ok(Box::new(tls_stream))
    } else {
        Ok(Box::new(tcp))
    }
}

/// Perform an HTTP/1.1 `101 Switching Protocols` client upgrade over an established transport.
pub async fn perform_client_upgrade<IO>(
    io: IO,
    authority: &str,
    path: &str,
    protocol: &'static str,
    bearer_token: Option<&str>,
) -> Result<TokioIo<hyper::upgrade::Upgraded>>
where
    IO: AsyncIo + 'static,
{
    let (mut sender, conn) = timeout(CONNECT_TIMEOUT, http1::handshake(TokioIo::new(io)))
        .await
        .map_err(|_| anyhow!("HTTP/1.1 handshake timed out"))?
        .context("HTTP/1.1 handshake failed")?;

    tokio::spawn(async move {
        let _ = conn.with_upgrades().await;
    });

    let mut req_builder = http::Request::builder()
        .method(http::Method::GET)
        .uri(path)
        .header(http::header::HOST, authority)
        .header(http::header::CONNECTION, "Upgrade")
        .header(http::header::UPGRADE, protocol);

    if let Some(tok) = bearer_token {
        req_builder = req_builder.header(http::header::AUTHORIZATION, format!("Bearer {tok}"));
    }

    let req = req_builder
        .body(Empty::<Bytes>::new())
        .context("failed to build upgrade HTTP request")?;

    let resp = timeout(CONNECT_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| anyhow!("HTTP upgrade request {path} timed out"))?
        .with_context(|| format!("HTTP upgrade request {path} failed"))?;

    let status = resp.status();
    if status != http::StatusCode::SWITCHING_PROTOCOLS {
        let body_bytes = resp
            .into_body()
            .collect()
            .await
            .map(|c| c.to_bytes())
            .unwrap_or_default();
        let detail = String::from_utf8_lossy(&body_bytes);
        bail!("hub rejected upgrade {path} with HTTP {status}: {detail}");
    }

    let upgraded = timeout(CONNECT_TIMEOUT, hyper::upgrade::on(resp))
        .await
        .map_err(|_| anyhow!("HTTP upgrade completion timed out"))?
        .context("HTTP upgrade completion failed")?;
    Ok(TokioIo::new(upgraded))
}

/// Supervised `syphon-broker agent` loop: maintains an auto-reconnecting reverse uplink to `syphon-broker hub`.
pub async fn run_agent(cfg: AgentConfig, cancel: CancellationToken) -> Result<()> {
    let default_tls = !cfg.insecure_http;
    let endpoint = ParsedHubEndpoint::parse(&cfg.hub, default_tls)?;
    if endpoint.use_tls && cfg.cookie.is_none() {
        bail!("syphon-broker agent TLS uplink requires --cookie (or SYPHON_COOKIE / SYPHON_TOKEN)");
    }

    let local_base = cfg.local_windowd.trim().trim_end_matches('/').to_string();
    let ctrl_client = build_peer_http_client(
        &local_base,
        None,
        cfg.cookie.as_deref(),
        Some(Duration::from_secs(10)),
    )?;
    let stream_client = build_peer_http_client(&local_base, None, cfg.cookie.as_deref(), None)?;
    let tcp_allow = Arc::new(cfg.tcp_allow);

    let mut backoff = BACKOFF_INITIAL;
    loop {
        if cancel.is_cancelled() {
            return Ok(());
        }

        let session_started = Instant::now();
        let res = run_single_uplink_session(
            &endpoint,
            &cfg.name,
            &local_base,
            cfg.cookie.as_deref(),
            cfg.windowd_token.as_deref(),
            cfg.socks5.as_deref(),
            &ctrl_client,
            &stream_client,
            tcp_allow.clone(),
            cfg.heartbeat_interval,
            cancel.clone(),
        )
        .await;

        if cancel.is_cancelled() {
            return Ok(());
        }

        if session_started.elapsed() >= STABLE_SESSION_THRESHOLD {
            backoff = BACKOFF_INITIAL;
        }
        if let Err(e) = res {
            warn!(
                node = %cfg.name,
                hub = %endpoint.authority,
                backoff_ms = backoff.as_millis() as u64,
                error = %e,
                "uplink session ended; reconnecting"
            );
        }

        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = backoff.saturating_mul(2).min(BACKOFF_MAX);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_uplink_session(
    endpoint: &ParsedHubEndpoint,
    name: &str,
    local_base: &str,
    cookie: Option<&str>,
    windowd_token: Option<&str>,
    socks5: Option<&str>,
    ctrl_client: &Client,
    stream_client: &Client,
    tcp_allow: Arc<HashMap<String, String>>,
    heartbeat_interval: Duration,
    cancel: CancellationToken,
) -> Result<()> {
    let raw_io = connect_hub_transport(endpoint, cookie, socks5).await?;
    let bearer = if endpoint.use_tls { None } else { cookie };
    let mut upgraded_io = perform_client_upgrade(
        raw_io,
        &endpoint.authority,
        "/_uplink",
        UPGRADE_MUX_PROTOCOL,
        bearer,
    )
    .await?;

    let (health, status) = probe_local_windowd(ctrl_client, local_base, windowd_token).await;
    let mut tcp_targets: Vec<String> = tcp_allow.keys().cloned().collect();
    tcp_targets.sort();

    let hello = AgentHello {
        name: name.to_string(),
        tcp_targets,
        health,
        status,
    };
    let hello_frame = RawFrame::json(FrameType::Hello, 0, &hello)?;
    write_raw_frame(&mut upgraded_io, &hello_frame).await?;

    info!(
        node = %name,
        hub = %endpoint.authority,
        tls = endpoint.use_tls,
        local = %local_base,
        "agent uplink registered with hub"
    );

    let t0 = Instant::now();
    let clock = Arc::new(move || t0.elapsed().as_nanos() as u64);
    let session_cancel = cancel.child_token();
    let _drop_guard = session_cancel.clone().drop_guard();
    let (mux, mut req_rx, mut ctrl_rx) =
        spawn_mux_session(upgraded_io, false, clock, session_cancel);

    let mut hb_ticker = tokio::time::interval(heartbeat_interval);
    hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume initial tick since `AgentHello` already shipped initial status.
    hb_ticker.tick().await;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            maybe_req = req_rx.recv() => {
                let Some(req) = maybe_req else {
                    bail!("uplink mux closed by hub");
                };
                match req {
                    IncomingMuxRequest::Http { stream_id, head, writer, reader } => {
                        let mux_c = mux.clone();
                        let ctrl_c = ctrl_client.clone();
                        let stream_c = stream_client.clone();
                        let base_c = local_base.to_string();
                        let tok_c = windowd_token.map(ToString::to_string);
                        tokio::spawn(async move {
                            handle_reverse_http(
                                mux_c,
                                stream_id,
                                head,
                                writer,
                                reader,
                                ctrl_c,
                                stream_c,
                                base_c,
                                tok_c,
                            )
                            .await;
                        });
                    }
                    IncomingMuxRequest::Tcp { stream_id, open, writer, reader } => {
                        let mux_c = mux.clone();
                        let allow_c = tcp_allow.clone();
                        tokio::spawn(async move {
                            handle_reverse_tcp(mux_c, stream_id, open.target, writer, reader, allow_c).await;
                        });
                    }
                }
            }
            ctrl = ctrl_rx.recv() => {
                if ctrl.is_none() {
                    bail!("uplink control stream closed");
                }
            }
            _ = hb_ticker.tick() => {
                let (h, s) = probe_local_windowd(ctrl_client, local_base, windowd_token).await;
                mux.send_heartbeat(&AgentHeartbeat { health: h, status: s }).await?;
            }
        }
    }
}

async fn probe_local_windowd(
    client: &Client,
    local_base: &str,
    windowd_token: Option<&str>,
) -> (Option<HealthResponse>, Option<StatusResponse>) {
    let h_url = format!("{local_base}/health");
    let mut h_req = client.get(&h_url);
    if let Some(tok) = windowd_token {
        h_req = h_req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let health = match h_req.send().await {
        Ok(r) if r.status().is_success() => r.json::<HealthResponse>().await.ok(),
        _ => None,
    };

    let s_url = format!("{local_base}/status");
    let mut s_req = client.get(&s_url);
    if let Some(tok) = windowd_token {
        s_req = s_req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let status = match s_req.send().await {
        Ok(r) if r.status().is_success() => r.json::<StatusResponse>().await.ok(),
        _ => None,
    };

    (health, status)
}

#[allow(clippy::too_many_arguments)]
async fn handle_reverse_http(
    mux: MuxHandle,
    stream_id: u32,
    head: MuxHttpRequestHead,
    mut writer: MuxStreamWriter,
    reader: MuxStreamReader,
    ctrl_client: Client,
    stream_client: Client,
    local_base: String,
    windowd_token: Option<String>,
) {
    let url = format!("{local_base}{}", head.path_and_query);
    let is_piece = head.path_and_query.starts_with("/piece/");
    let client = if is_piece {
        &stream_client
    } else {
        &ctrl_client
    };

    let Ok(method) = reqwest::Method::from_bytes(head.method.as_bytes()) else {
        let _ = send_local_error(&mux, stream_id, &mut writer, 400, "invalid HTTP method").await;
        return;
    };

    let mut req = client.request(method, &url);
    let mut saw_auth = false;
    for (k, v) in &head.headers {
        if is_hop_by_hop_header(k) {
            continue;
        }
        if k.eq_ignore_ascii_case("authorization") {
            if windowd_token.is_some() {
                // Agent owns authentication to its local loopback syphon-windowd when configured.
                continue;
            }
            saw_auth = true;
        }
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(tok) = &windowd_token {
        req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    } else if saw_auth {
        // Upstream Authorization header was already preserved above.
    }

    if head.has_body {
        let req_stream = futures::stream::unfold(reader, |mut r| async move {
            match r.next_chunk().await {
                Ok(Some(chunk)) => Some((Ok::<Bytes, std::io::Error>(chunk), r)),
                Ok(None) => None,
                Err(e) => Some((Err(e), r)),
            }
        });
        req = req.body(reqwest::Body::wrap_stream(req_stream));
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            let _ = send_local_error(
                &mux,
                stream_id,
                &mut writer,
                502,
                &format!("local syphon-windowd unreachable: {e}"),
            )
            .await;
            return;
        }
    };

    let status = resp.status().as_u16();
    let mut resp_headers = Vec::new();
    for (k, v) in resp.headers() {
        if is_hop_by_hop_header(k.as_str()) {
            continue;
        }
        if let Ok(vs) = v.to_str() {
            resp_headers.push((k.as_str().to_string(), vs.to_string()));
        }
    }

    let has_body = !head.method.eq_ignore_ascii_case("HEAD");
    if mux
        .send_http_response_head(
            stream_id,
            &MuxHttpResponseHead {
                status,
                headers: resp_headers,
                has_body,
            },
        )
        .await
        .is_err()
    {
        return;
    }

    if !has_body {
        let _ = writer.finish().await;
        return;
    }

    // Stream response chunks (`<= 64 KiB` mux frames with per-stream flow control). If the hub
    // consumer disconnects mid-piece, `writer.write_chunk` immediately returns `ConnectionReset`,
    // dropping `resp` and releasing `syphon-windowd`'s `SlotReadGuard` without reading further disk I/O.
    let mut byte_stream = resp.bytes_stream();
    while let Some(item) = byte_stream.next().await {
        match item {
            Ok(chunk) if !chunk.is_empty() => {
                if writer.write_chunk(chunk).await.is_err() {
                    debug!(
                        stream_id,
                        "reverse HTTP response stream cancelled by downstream"
                    );
                    return;
                }
            }
            Ok(_) => {}
            Err(e) => {
                writer
                    .reset(&format!("local windowd stream read error: {e}"))
                    .await;
                return;
            }
        }
    }
    let _ = writer.finish().await;
}

async fn send_local_error(
    mux: &MuxHandle,
    stream_id: u32,
    writer: &mut MuxStreamWriter,
    status: u16,
    msg: &str,
) -> Result<()> {
    mux.send_http_response_head(
        stream_id,
        &MuxHttpResponseHead {
            status,
            headers: vec![(
                "content-type".to_string(),
                "text/plain; charset=utf-8".to_string(),
            )],
            has_body: true,
        },
    )
    .await?;
    writer
        .write_chunk(Bytes::copy_from_slice(msg.as_bytes()))
        .await?;
    writer.finish().await?;
    Ok(())
}

async fn handle_reverse_tcp(
    mux: MuxHandle,
    stream_id: u32,
    target: String,
    mut writer: MuxStreamWriter,
    reader: MuxStreamReader,
    tcp_allow: Arc<HashMap<String, String>>,
) {
    let Some(dest_addr) = tcp_allow.get(&target) else {
        let _ = mux
            .send_tcp_open_ack(
                stream_id,
                &MuxTcpOpenAck {
                    ok: false,
                    error: Some(format!("target {target:?} not in agent --tcp-allow")),
                },
            )
            .await;
        writer.reset("forbidden target").await;
        return;
    };

    let mut local_tcp = match timeout(Duration::from_secs(10), TcpStream::connect(dest_addr)).await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            let _ = mux
                .send_tcp_open_ack(
                    stream_id,
                    &MuxTcpOpenAck {
                        ok: false,
                        error: Some(format!("connect {dest_addr} failed: {e}")),
                    },
                )
                .await;
            writer.reset("local tcp connect failed").await;
            return;
        }
        Err(_) => {
            let _ = mux
                .send_tcp_open_ack(
                    stream_id,
                    &MuxTcpOpenAck {
                        ok: false,
                        error: Some(format!("connect {dest_addr} timed out")),
                    },
                )
                .await;
            writer.reset("local tcp connect timeout").await;
            return;
        }
    };
    let _ = local_tcp.set_nodelay(true);

    if mux
        .send_tcp_open_ack(
            stream_id,
            &MuxTcpOpenAck {
                ok: true,
                error: None,
            },
        )
        .await
        .is_err()
    {
        return;
    }

    let mut mux_stream = MuxDuplexStream::new(reader, writer);
    let _ = tokio::io::copy_bidirectional(&mut local_tcp, &mut mux_stream).await;
    let _ = local_tcp.shutdown().await;
    let _ = mux_stream.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::ParsedHubEndpoint;

    #[test]
    fn parses_hub_endpoints_across_schemes_and_ipv6() {
        let e1 = ParsedHubEndpoint::parse("198.51.100.10:65226", true).unwrap();
        assert!(e1.use_tls);
        assert_eq!(e1.host, "198.51.100.10");
        assert_eq!(e1.port, 65226);
        assert_eq!(e1.authority, "198.51.100.10:65226");

        let e2 = ParsedHubEndpoint::parse("127.0.0.1:65226", false).unwrap();
        assert!(!e2.use_tls);

        let e3 = ParsedHubEndpoint::parse("http://hub-1.example:65226/", true).unwrap();
        assert!(!e3.use_tls);
        assert_eq!(e3.authority, "hub-1.example:65226");

        let e4 = ParsedHubEndpoint::parse("https://[::1]:65226", false).unwrap();
        assert!(e4.use_tls);
        assert_eq!(e4.port, 65226);
    }
}
