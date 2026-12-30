use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::cookie_tls;
use crate::mux::{FrameType, MuxControlEvent, read_raw_frame, spawn_mux_session};
use crate::protocol::{AgentHello, HubHealthResponse, UPGRADE_MUX_PROTOCOL, UPGRADE_TCP_PROTOCOL};
use crate::registry::{DirectPeerSpec, NodeRegistry, ProbePolicy};

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const UPLINK_HELLO_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct HubConfig {
    pub listen: SocketAddr,
    pub cookie: Option<String>,
    pub insecure_http: bool,
    pub windowd_token: Option<String>,
    pub peers: Vec<DirectPeerSpec>,
    pub tcp_allow: HashMap<(Option<String>, String), String>,
    pub probe_policy: ProbePolicy,
}

pub struct HubState {
    pub registry: Arc<NodeRegistry>,
    /// When `insecure_http` is used with `--cookie`, HTTP requests require Bearer auth.
    /// Under cookie-mTLS (`insecure_http == false`), the TLS handshake already enforces mutual
    /// possession of the cookie before any HTTP bytes are parsed.
    pub bearer_secret: Option<String>,
    pub started_at: Instant,
    pub cancel: CancellationToken,
}

impl HubState {
    fn check_http_auth(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let Some(expected) = self.bearer_secret.as_deref() else {
            return Ok(());
        };
        let provided = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        let h_a = Sha256::digest(provided.as_bytes());
        let h_b = Sha256::digest(expected.as_bytes());
        if h_a.ct_eq(&h_b).into() {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED)
        }
    }
}

pub fn build_hub_state(cfg: &HubConfig, cancel: CancellationToken) -> Result<Arc<HubState>> {
    if !cfg.insecure_http && cfg.cookie.is_none() {
        bail!(
            "cookie-mTLS requires --cookie (or BT_CLUSTER_COOKIE / BT_WINDOWD_TOKEN); pass --insecure-http only for trusted loopback/test plain HTTP"
        );
    }

    let registry = NodeRegistry::new(
        cfg.probe_policy.clone(),
        cfg.cookie.clone(),
        cfg.windowd_token.clone(),
        cfg.tcp_allow.clone(),
        cancel.clone(),
    );
    for peer in &cfg.peers {
        registry.add_direct_peer(peer.clone())?;
    }

    let bearer_secret = if cfg.insecure_http {
        cfg.cookie.clone()
    } else {
        None
    };

    Ok(Arc::new(HubState {
        registry,
        bearer_secret,
        started_at: Instant::now(),
        cancel,
    }))
}

pub fn build_hub_router(state: Arc<HubState>) -> Router {
    Router::new()
        .route("/health", get(handle_hub_health))
        .route("/cluster", get(handle_get_cluster))
        .route(
            "/cluster/torrent",
            post(handle_broadcast_torrent).layer(DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route("/cluster/purge", post(handle_broadcast_purge))
        .route("/nodes/{name}", any(handle_forward_node_root))
        .route("/nodes/{name}/{*path}", any(handle_forward_node_path))
        .route("/_uplink", get(handle_agent_uplink))
        .route("/_tcp/{node}/{target}", get(handle_tcp_upgrade))
        .with_state(state)
}

/// Bind and serve `syphon-broker hub` on an already-bound `TcpListener` (supporting both cookie-mTLS
/// and `--insecure-http` with HTTP/1.1 connection upgrades).
pub async fn serve_hub_on_listener(
    listener: TcpListener,
    cfg: HubConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let tls_acceptor = if cfg.insecure_http {
        None
    } else {
        let cookie = cfg
            .cookie
            .as_deref()
            .context("missing cookie for TLS hub")?;
        let server_cfg = cookie_tls::server_config(cookie)?;
        Some(TlsAcceptor::from(Arc::new(server_cfg)))
    };

    let state = build_hub_state(&cfg, cancel.clone())?;
    let router = build_hub_router(state);
    let local_addr = listener.local_addr()?;

    info!(
        listen = %local_addr,
        tls = tls_acceptor.is_some(),
        cookie_fp = cfg
            .cookie
            .as_deref()
            .map(cookie_tls::cookie_fingerprint)
            .unwrap_or_else(|| "none".to_string()),
        static_peers = cfg.peers.len(),
        "syphon-broker hub listening"
    );

    loop {
        let accepted = tokio::select! {
            _ = cancel.cancelled() => break,
            res = listener.accept() => res,
        };
        let (tcp_stream, peer_addr) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                warn!(error = %e, "hub TCP accept error");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let _ = tcp_stream.set_nodelay(true);

        let router_conn = router.clone();
        let acceptor_conn = tls_acceptor.clone();
        let conn_cancel = cancel.clone();
        tokio::spawn(async move {
            let service = TowerToHyperService::new(router_conn);
            if let Some(acceptor) = acceptor_conn {
                let tls_stream = match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(tcp_stream))
                    .await
                {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        debug!(peer = %peer_addr, error = %e, "rejected unauthorized/invalid cookie-mTLS client");
                        return;
                    }
                    Err(_) => {
                        debug!(peer = %peer_addr, "cookie-mTLS handshake timed out");
                        return;
                    }
                };
                let conn = http1::Builder::new()
                    .keep_alive(true)
                    .preserve_header_case(true)
                    .serve_connection(TokioIo::new(tls_stream), service)
                    .with_upgrades();
                tokio::pin!(conn);
                tokio::select! {
                    _ = conn_cancel.cancelled() => {
                        conn.as_mut().graceful_shutdown();
                        let _ = timeout(Duration::from_millis(250), &mut conn).await;
                    }
                    res = &mut conn => {
                        if let Err(e) = res {
                            debug!(peer = %peer_addr, error = %e, "TLS HTTP connection ended");
                        }
                    }
                }
            } else {
                let conn = http1::Builder::new()
                    .keep_alive(true)
                    .preserve_header_case(true)
                    .serve_connection(TokioIo::new(tcp_stream), service)
                    .with_upgrades();
                tokio::pin!(conn);
                tokio::select! {
                    _ = conn_cancel.cancelled() => {
                        conn.as_mut().graceful_shutdown();
                        let _ = timeout(Duration::from_millis(250), &mut conn).await;
                    }
                    res = &mut conn => {
                        if let Err(e) = res {
                            debug!(peer = %peer_addr, error = %e, "HTTP connection ended");
                        }
                    }
                }
            }
        });
    }

    Ok(())
}

pub async fn run_hub(cfg: HubConfig, cancel: CancellationToken) -> Result<()> {
    let listener = TcpListener::bind(cfg.listen)
        .await
        .with_context(|| format!("failed to bind hub on {}", cfg.listen))?;
    serve_hub_on_listener(listener, cfg, cancel).await
}

async fn handle_hub_health(State(state): State<Arc<HubState>>, headers: HeaderMap) -> Response {
    if let Err(code) = state.check_http_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let snap = state.registry.cluster_snapshot();
    Json(HubHealthResponse {
        ok: true,
        total_nodes: snap.total_nodes,
        online_nodes: snap.online_nodes,
        uptime_sec: snap.hub_uptime_sec,
    })
    .into_response()
}

async fn handle_get_cluster(State(state): State<Arc<HubState>>, headers: HeaderMap) -> Response {
    if let Err(code) = state.check_http_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    Json(state.registry.cluster_snapshot()).into_response()
}

async fn handle_broadcast_torrent(
    State(state): State<Arc<HubState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(code) = state.check_http_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, "empty torrent body").into_response();
    }
    Json(state.registry.broadcast_torrent(body).await).into_response()
}

async fn handle_broadcast_purge(
    State(state): State<Arc<HubState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(code) = state.check_http_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let opt_body = if body.is_empty() { None } else { Some(body) };
    Json(state.registry.broadcast_purge_with_body(opt_body).await).into_response()
}

async fn handle_forward_node_root(
    State(state): State<Arc<HubState>>,
    AxumPath(name): AxumPath<String>,
    req: Request,
) -> Response {
    forward_node_inner(state, name, String::new(), req).await
}

async fn handle_forward_node_path(
    State(state): State<Arc<HubState>>,
    AxumPath((name, path)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    forward_node_inner(state, name, path, req).await
}

async fn forward_node_inner(
    state: Arc<HubState>,
    name: String,
    subpath: String,
    req: Request,
) -> Response {
    if let Err(code) = state.check_http_auth(req.headers()) {
        return (code, "unauthorized").into_response();
    }
    let clean = subpath.trim_start_matches('/');
    let mut target_pq = format!("/{clean}");
    if let Some(q) = req.uri().query()
        && !q.is_empty()
    {
        target_pq.push('?');
        target_pq.push_str(q);
    }
    let (parts, body) = req.into_parts();
    state
        .registry
        .forward_http(&name, parts.method, target_pq, parts.headers, body)
        .await
}

async fn handle_agent_uplink(State(state): State<Arc<HubState>>, mut req: Request) -> Response {
    if let Err(code) = state.check_http_auth(req.headers()) {
        return (code, "unauthorized").into_response();
    }
    let upgrade_hdr = req
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !upgrade_hdr.eq_ignore_ascii_case(UPGRADE_MUX_PROTOCOL) {
        return (
            StatusCode::UPGRADE_REQUIRED,
            format!("expected Upgrade: {UPGRADE_MUX_PROTOCOL}"),
        )
            .into_response();
    }

    let on_upgrade = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        let upgraded = match on_upgrade.await {
            Ok(u) => u,
            Err(e) => {
                warn!(error = %e, "agent uplink HTTP upgrade failed");
                return;
            }
        };
        let mut io = TokioIo::new(upgraded);
        let hello_frame = match timeout(UPLINK_HELLO_TIMEOUT, read_raw_frame(&mut io)).await {
            Ok(Ok(Some(f))) if f.frame_type == FrameType::Hello => f,
            Ok(Ok(_)) => {
                warn!("uplink connection did not start with AgentHello frame");
                return;
            }
            Ok(Err(e)) => {
                warn!(error = %e, "failed reading AgentHello frame");
                return;
            }
            Err(_) => {
                warn!("timed out waiting for AgentHello frame");
                return;
            }
        };
        let hello: AgentHello = match hello_frame.decode_json::<AgentHello>() {
            Ok(h) if !h.name.trim().is_empty() => h,
            _ => {
                warn!("invalid AgentHello payload");
                return;
            }
        };

        let node_name = hello.name.trim().to_string();
        let t0 = Instant::now();
        let clock = Arc::new(move || t0.elapsed().as_nanos() as u64);
        let (mux, _incoming_reqs, mut ctrl_rx) =
            spawn_mux_session(io, true, clock.clone(), state.cancel.clone());
        let session_id = state.registry.register_uplink(hello, mux.clone());

        // Trigger an immediate RTT ping so `/cluster` shows `rtt_ms` right away.
        let _ = mux.send_ping(clock()).await;
        let mut ping_ticker = tokio::time::interval(state.registry.uplink_ping_interval());
        ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick since we just sent an initial ping.
        ping_ticker.tick().await;

        loop {
            tokio::select! {
                _ = state.cancel.cancelled() => break,
                ev = ctrl_rx.recv() => {
                    match ev {
                        Some(MuxControlEvent::Heartbeat(hb)) => {
                            state.registry.update_uplink_heartbeat(&node_name, session_id, *hb);
                        }
                        Some(MuxControlEvent::Pong { rtt_ms }) => {
                            state.registry.update_uplink_rtt(&node_name, session_id, rtt_ms);
                        }
                        None => break,
                    }
                }
                _ = ping_ticker.tick() => {
                    if mux.send_ping(clock()).await.is_err() {
                        break;
                    }
                }
            }
        }

        state
            .registry
            .unregister_uplink(&node_name, session_id, "uplink socket closed");
    });

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(
            header::UPGRADE,
            HeaderValue::from_static(UPGRADE_MUX_PROTOCOL),
        )
        .body(axum::body::Body::empty())
        .unwrap()
}

async fn handle_tcp_upgrade(
    State(state): State<Arc<HubState>>,
    AxumPath((node, target)): AxumPath<(String, String)>,
    mut req: Request,
) -> Response {
    if let Err(code) = state.check_http_auth(req.headers()) {
        return (code, "unauthorized").into_response();
    }
    let upgrade_hdr = req
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !upgrade_hdr.eq_ignore_ascii_case(UPGRADE_TCP_PROTOCOL) {
        return (
            StatusCode::UPGRADE_REQUIRED,
            format!("expected Upgrade: {UPGRADE_TCP_PROTOCOL}"),
        )
            .into_response();
    }

    // Open and authorize the target stream BEFORE returning `101 Switching Protocols` so
    // unauthorized/unreachable targets immediately fail with clean HTTP 403/404/502/503!
    let mut remote_io = match state.registry.open_tcp_tunnel(&node, &target).await {
        Ok(io) => io,
        Err((code, msg)) => return (code, msg).into_response(),
    };

    let on_upgrade = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        let upgraded = match on_upgrade.await {
            Ok(u) => u,
            Err(e) => {
                debug!(node = %node, target = %target, error = %e, "client TCP upgrade aborted");
                return;
            }
        };
        let mut client_io = TokioIo::new(upgraded);
        tokio::select! {
            _ = state.cancel.cancelled() => {}
            _ = tokio::io::copy_bidirectional(&mut client_io, &mut remote_io) => {}
        }
        let _ = client_io.shutdown().await;
        let _ = remote_io.shutdown().await;
    });

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(
            header::UPGRADE,
            HeaderValue::from_static(UPGRADE_TCP_PROTOCOL),
        )
        .body(axum::body::Body::empty())
        .unwrap()
}
