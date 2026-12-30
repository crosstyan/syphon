use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use arc_swap::ArcSwap;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bt_common::api::{HealthResponse, PurgeResponse, StatusResponse};
use bytes::Bytes;
use dashmap::DashMap;
use futures::StreamExt;
use reqwest::{Client, Proxy};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::cookie_tls;
use crate::mux::{MuxHandle, MuxStreamReader};
use crate::protocol::{
    AgentHeartbeat, AgentHello, ClusterBroadcastResponse, ClusterNodeInfo, ClusterResponse,
    MuxHttpRequestHead, NodeBroadcastOutcome, NodeHealthState, NodeMode,
};

const CTRL_FORWARD_TIMEOUT: Duration = Duration::from_secs(30);
const RESP_HEAD_TIMEOUT: Duration = Duration::from_secs(45);
const EWMA_ALPHA: f64 = 0.30;

pub trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncIo for T {}
pub type BoxedIo = Box<dyn AsyncIo>;

#[derive(Debug, Clone)]
pub struct ProbePolicy {
    pub probe_interval: Duration,
    pub probe_timeout: Duration,
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    pub quarantine_threshold: u32,
    pub uplink_ping_interval: Duration,
}

impl Default for ProbePolicy {
    fn default() -> Self {
        Self {
            probe_interval: Duration::from_secs(5),
            probe_timeout: Duration::from_secs(5),
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            quarantine_threshold: 3,
            uplink_ping_interval: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DirectPeerSpec {
    pub name: String,
    pub base_url: String,
    pub proxy: Option<String>,
    pub token: Option<String>,
}

impl DirectPeerSpec {
    /// Parse `--peer name=http://host:65225[@socks5h://...|@none]` or `https://...`.
    pub fn parse(raw: &str, default_token: Option<&str>) -> Result<Self> {
        let (name, rest) = raw
            .split_once('=')
            .ok_or_else(|| anyhow!("invalid --peer {raw:?}; expected name=http(s)://host:port[@proxy]"))?;
        let (url, proxy) = if let Some((u, p)) = rest.split_once('@') {
            let p_opt = if p.is_empty()
                || p.eq_ignore_ascii_case("none")
                || p.eq_ignore_ascii_case("direct")
            {
                None
            } else {
                Some(p.to_string())
            };
            (u, p_opt)
        } else {
            (rest, None)
        };

        let name = name.trim();
        let url = url.trim().trim_end_matches('/');
        if name.is_empty() || (!url.starts_with("http://") && !url.starts_with("https://")) {
            bail!("invalid --peer {raw:?}; expected name=http://... or name=https://...");
        }
        Ok(Self {
            name: name.to_string(),
            base_url: url.to_string(),
            proxy,
            token: default_token.map(ToString::to_string),
        })
    }
}

/// Parse `--tcp-allow target=host:port` (agent/hub) or `--tcp-allow node:target=host:port` (hub).
pub fn parse_tcp_allow_entry(raw: &str) -> Result<(Option<String>, String, String)> {
    let (lhs, addr) = raw
        .split_once('=')
        .ok_or_else(|| anyhow!("invalid --tcp-allow {raw:?}; expected [node:]target=host:port"))?;
    let lhs = lhs.trim();
    let addr = addr.trim();
    if lhs.is_empty() || addr.is_empty() || !addr.contains(':') {
        bail!("invalid --tcp-allow {raw:?}; expected [node:]target=host:port");
    }
    if let Some((node, target)) = lhs.split_once(':') {
        let node = node.trim();
        let target = target.trim();
        if node.is_empty() || target.is_empty() {
            bail!("invalid --tcp-allow {raw:?}");
        }
        Ok((Some(node.to_string()), target.to_string(), addr.to_string()))
    } else {
        Ok((None, lhs.to_string(), addr.to_string()))
    }
}

#[derive(Clone)]
struct DirectTransport {
    base_url: String,
    token: Option<String>,
    ctrl_client: Client,
    stream_client: Client,
    probe_nudge: Arc<Notify>,
}

#[derive(Clone)]
struct UplinkTransport {
    session_id: u64,
    mux: MuxHandle,
    tcp_targets: Vec<String>,
}

#[derive(Clone)]
enum NodeTransport {
    Direct(DirectTransport),
    Uplink(Option<UplinkTransport>),
}

#[derive(Debug, Clone)]
struct NodeSnapshot {
    mode: NodeMode,
    state: NodeHealthState,
    rtt_ms: Option<f64>,
    consecutive_failures: u32,
    last_ok_at: Option<Instant>,
    last_error: Option<String>,
    tcp_targets: Vec<String>,
    health: Option<HealthResponse>,
    status: Option<StatusResponse>,
}

impl NodeSnapshot {
    fn online(&self) -> bool {
        match self.state {
            NodeHealthState::Up => true,
            NodeHealthState::Degraded => self.last_ok_at.is_some(),
            NodeHealthState::Quarantined => false,
        }
    }

    fn to_info(&self, name: &str, now: Instant) -> ClusterNodeInfo {
        ClusterNodeInfo {
            name: name.to_string(),
            mode: self.mode,
            state: self.state,
            online: self.online(),
            rtt_ms: self.rtt_ms,
            consecutive_failures: self.consecutive_failures,
            last_ok_age_ms: self
                .last_ok_at
                .map(|t| now.saturating_duration_since(t).as_millis() as u64),
            last_error: self.last_error.clone(),
            tcp_targets: self.tcp_targets.clone(),
            health: self.health.clone(),
            status: self.status.clone(),
        }
    }
}

struct NodeEntry {
    name: String,
    transport: ArcSwap<NodeTransport>,
    snapshot: ArcSwap<NodeSnapshot>,
}

pub struct NodeRegistry {
    started_at: Instant,
    policy: ProbePolicy,
    cookie: Option<String>,
    windowd_token: Option<String>,
    next_session_id: AtomicU64,
    nodes: DashMap<String, Arc<NodeEntry>>,
    /// Hub-side direct TCP forward targets: `(Option<node>, target) -> host:port`.
    hub_tcp_allow: HashMap<(Option<String>, String), String>,
    cancel: CancellationToken,
}

impl NodeRegistry {
    pub fn new(
        policy: ProbePolicy,
        cookie: Option<String>,
        windowd_token: Option<String>,
        hub_tcp_allow: HashMap<(Option<String>, String), String>,
        cancel: CancellationToken,
    ) -> Arc<Self> {
        Arc::new(Self {
            started_at: Instant::now(),
            policy,
            cookie,
            windowd_token,
            next_session_id: AtomicU64::new(1),
            nodes: DashMap::new(),
            hub_tcp_allow,
            cancel,
        })
    }

    pub fn uptime_sec(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    /// Spawn a supervised `NodeActor` for a static/direct `bt-windowd` peer.
    pub fn add_direct_peer(self: &Arc<Self>, spec: DirectPeerSpec) -> Result<()> {
        let ctrl_client = build_peer_http_client(
            &spec.base_url,
            spec.proxy.as_deref(),
            self.cookie.as_deref(),
            Some(self.policy.probe_timeout),
        )?;
        let stream_client = build_peer_http_client(
            &spec.base_url,
            spec.proxy.as_deref(),
            self.cookie.as_deref(),
            None,
        )?;
        let probe_nudge = Arc::new(Notify::new());
        let direct = DirectTransport {
            base_url: spec.base_url.clone(),
            token: spec.token.clone().or_else(|| self.windowd_token.clone()),
            ctrl_client,
            stream_client,
            probe_nudge: probe_nudge.clone(),
        };

        let mut tcp_targets: Vec<String> = self
            .hub_tcp_allow
            .keys()
            .filter_map(|(n_opt, t)| match n_opt {
                Some(n) if n == &spec.name => Some(t.clone()),
                _ => None,
            })
            .collect();
        tcp_targets.sort();
        tcp_targets.dedup();

        let entry = Arc::new(NodeEntry {
            name: spec.name.clone(),
            transport: ArcSwap::from_pointee(NodeTransport::Direct(direct.clone())),
            snapshot: ArcSwap::from_pointee(NodeSnapshot {
                mode: NodeMode::Direct,
                state: NodeHealthState::Degraded,
                rtt_ms: None,
                consecutive_failures: 0,
                last_ok_at: None,
                last_error: None,
                tcp_targets,
                health: None,
                status: None,
            }),
        });
        self.nodes.insert(spec.name.clone(), entry.clone());

        let policy = self.policy.clone();
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            run_direct_node_actor(entry, direct, policy, cancel).await;
        });

        Ok(())
    }

    /// Register or replace a dynamic reverse outbound agent uplink in the registry.
    pub fn register_uplink(self: &Arc<Self>, hello: AgentHello, mux: MuxHandle) -> u64 {
        let session_id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
        let mut tcp_targets = hello.tcp_targets;
        for (n_opt, t) in self.hub_tcp_allow.keys() {
            if n_opt.as_deref() == Some(hello.name.as_str()) {
                tcp_targets.push(t.clone());
            }
        }
        tcp_targets.sort();
        tcp_targets.dedup();

        let transport = NodeTransport::Uplink(Some(UplinkTransport {
            session_id,
            mux,
            tcp_targets: tcp_targets.clone(),
        }));
        let snap = NodeSnapshot {
            mode: NodeMode::Uplink,
            state: NodeHealthState::Up,
            rtt_ms: None,
            consecutive_failures: 0,
            last_ok_at: Some(Instant::now()),
            last_error: None,
            tcp_targets,
            health: hello.health,
            status: hello.status,
        };

        if let Some(existing) = self.nodes.get(&hello.name) {
            existing.transport.store(Arc::new(transport));
            existing.snapshot.store(Arc::new(snap));
        } else {
            let entry = Arc::new(NodeEntry {
                name: hello.name.clone(),
                transport: ArcSwap::from_pointee(transport),
                snapshot: ArcSwap::from_pointee(snap),
            });
            self.nodes.insert(hello.name.clone(), entry);
        }

        info!(node = %hello.name, session_id, "registered reverse agent uplink");
        session_id
    }

    pub fn update_uplink_heartbeat(&self, name: &str, session_id: u64, hb: AgentHeartbeat) {
        let Some(entry) = self.nodes.get(name) else {
            return;
        };
        if !matches_uplink_session(&entry.transport.load(), session_id) {
            return;
        }
        let prev = entry.snapshot.load();
        let next = NodeSnapshot {
            mode: NodeMode::Uplink,
            state: NodeHealthState::Up,
            rtt_ms: prev.rtt_ms,
            consecutive_failures: 0,
            last_ok_at: Some(Instant::now()),
            last_error: None,
            tcp_targets: prev.tcp_targets.clone(),
            health: hb.health.or_else(|| prev.health.clone()),
            status: hb.status.or_else(|| prev.status.clone()),
        };
        entry.snapshot.store(Arc::new(next));
    }

    pub fn update_uplink_rtt(&self, name: &str, session_id: u64, sample_ms: f64) {
        let Some(entry) = self.nodes.get(name) else {
            return;
        };
        if !matches_uplink_session(&entry.transport.load(), session_id) {
            return;
        }
        let prev = entry.snapshot.load();
        let rtt_ms = Some(update_ewma(prev.rtt_ms, sample_ms));
        let mut next = (**prev).clone();
        next.rtt_ms = rtt_ms;
        next.last_ok_at = Some(Instant::now());
        entry.snapshot.store(Arc::new(next));
    }

    /// Quarantine an uplink session on disconnect ONLY if no newer reconnect session replaced it.
    pub fn unregister_uplink(&self, name: &str, session_id: u64, reason: &str) {
        let Some(entry) = self.nodes.get(name) else {
            return;
        };
        if !matches_uplink_session(&entry.transport.load(), session_id) {
            return;
        }
        entry
            .transport
            .store(Arc::new(NodeTransport::Uplink(None)));
        let prev = entry.snapshot.load();
        let mut next = (**prev).clone();
        next.state = NodeHealthState::Quarantined;
        next.consecutive_failures = next.consecutive_failures.saturating_add(1);
        next.last_error = Some(reason.to_string());
        entry.snapshot.store(Arc::new(next));
        warn!(node = %name, session_id, reason, "uplink disconnected; node quarantined");
    }

    pub fn uplink_ping_interval(&self) -> Duration {
        self.policy.uplink_ping_interval
    }

    /// Lock-free ETS-style snapshot of all registered cluster nodes, sorted deterministically by name.
    pub fn cluster_snapshot(&self) -> ClusterResponse {
        let now = Instant::now();
        let mut nodes: Vec<ClusterNodeInfo> = self
            .nodes
            .iter()
            .map(|item| {
                let entry = item.value();
                entry.snapshot.load().to_info(&entry.name, now)
            })
            .collect();
        nodes.sort_by(|a, b| a.name.cmp(&b.name));
        let online_nodes = nodes.iter().filter(|n| n.online).count();
        ClusterResponse {
            hub_uptime_sec: self.uptime_sec(),
            total_nodes: nodes.len(),
            online_nodes,
            nodes,
        }
    }

    /// Concurrently broadcast `POST /torrent` across all online nodes.
    pub async fn broadcast_torrent(
        &self,
        torrent_bytes: Bytes,
    ) -> ClusterBroadcastResponse<HealthResponse> {
        let targets = self.online_node_entries();
        let futs = targets.into_iter().map(|entry| {
            let body = torrent_bytes.clone();
            async move {
                let t0 = Instant::now();
                let res = self
                    .invoke_node_json::<HealthResponse>(
                        &entry,
                        Method::POST,
                        "/torrent",
                        Some(body),
                    )
                    .await;
                let rtt_ms = t0.elapsed().as_millis() as u64;
                nudge_probe_if_direct(&entry);
                (entry.name.clone(), res, rtt_ms)
            }
        });

        collect_broadcast(futures::future::join_all(futs).await)
    }

    /// Concurrently broadcast `POST /purge` across all online nodes (supporting empty body or
    /// optional JSON `PurgeRequest`, e.g. `{"include_active":true}`).
    pub async fn broadcast_purge(&self) -> ClusterBroadcastResponse<PurgeResponse> {
        self.broadcast_purge_with_body(None).await
    }

    pub async fn broadcast_purge_with_body(
        &self,
        body: Option<Bytes>,
    ) -> ClusterBroadcastResponse<PurgeResponse> {
        let targets = self.online_node_entries();
        let futs = targets.into_iter().map(|entry| {
            let b = body.clone();
            async move {
                let t0 = Instant::now();
                let res = self
                    .invoke_node_json_typed::<PurgeResponse>(
                        &entry,
                        Method::POST,
                        "/purge",
                        b.as_ref().map(|_| "application/json"),
                        b,
                    )
                    .await;
                let rtt_ms = t0.elapsed().as_millis() as u64;
                nudge_probe_if_direct(&entry);
                (entry.name.clone(), res, rtt_ms)
            }
        });

        collect_broadcast(futures::future::join_all(futs).await)
    }

    /// Forward an arbitrary `bt-windowd` HTTP request (`/status`, `/health`, `/torrent`, `/lease`,
    /// `/piece/{id}` with `Range`, `/ack`, `/purge`, etc.) to `node_name`, streaming request and
    /// response chunks with zero whole-piece buffering.
    pub async fn forward_http(
        &self,
        node_name: &str,
        method: Method,
        path_and_query: String,
        headers: HeaderMap,
        body: Body,
    ) -> Response {
        let Some(entry) = self.nodes.get(node_name).map(|e| e.value().clone()) else {
            return (
                StatusCode::NOT_FOUND,
                format!("unknown cluster node {node_name:?}"),
            )
                .into_response();
        };

        let transport = entry.transport.load_full();
        match transport.as_ref() {
            NodeTransport::Direct(direct) => {
                let res = forward_direct_http(direct, method, &path_and_query, &headers, body).await;
                res.unwrap_or_else(|e| {
                    (StatusCode::BAD_GATEWAY, format!("direct peer error: {e:#}")).into_response()
                })
            }
            NodeTransport::Uplink(Some(uplink)) => {
                let res = forward_uplink_http(
                    &uplink.mux,
                    self.windowd_token.as_deref(),
                    method,
                    path_and_query,
                    &headers,
                    body,
                )
                .await;
                res.unwrap_or_else(|e| {
                    (StatusCode::BAD_GATEWAY, format!("uplink forward error: {e:#}")).into_response()
                })
            }
            NodeTransport::Uplink(None) => (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("uplink node {node_name:?} is currently disconnected"),
            )
                .into_response(),
        }
    }

    /// Open a bidirectional TCP stream to `target` on `node_name` (either over an uplinked agent's
    /// reverse mux or via a hub-side `--tcp-allow` rule). Returns `(StatusCode, message)` on rejection.
    pub async fn open_tcp_tunnel(
        &self,
        node_name: &str,
        target: &str,
    ) -> std::result::Result<BoxedIo, (StatusCode, String)> {
        // 1. Check node-scoped hub-local allowlist (`--tcp-allow node:target=host:port`), or
        //    unscoped `--tcp-allow target=host:port` when `node_name` is "hub" or "local".
        if let Some(addr) = self
            .hub_tcp_allow
            .get(&(Some(node_name.to_string()), target.to_string()))
            .or_else(|| {
                if node_name == "hub" || node_name == "local" {
                    self.hub_tcp_allow.get(&(None, target.to_string()))
                } else {
                    None
                }
            })
        {
            let stream = timeout(Duration::from_secs(10), TcpStream::connect(addr))
                .await
                .map_err(|_| {
                    (
                        StatusCode::GATEWAY_TIMEOUT,
                        format!("TCP connect to {addr} timed out"),
                    )
                })?
                .map_err(|e| {
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("TCP connect to {addr} failed: {e}"),
                    )
                })?;
            let _ = stream.set_nodelay(true);
            return Ok(Box::new(stream));
        }

        // 2. Otherwise dispatch through an uplinked agent that explicitly advertised `target`.
        let Some(entry) = self.nodes.get(node_name).map(|e| e.value().clone()) else {
            if self.hub_tcp_allow.contains_key(&(None, target.to_string())) {
                return Err((
                    StatusCode::NOT_FOUND,
                    format!("unknown node {node_name:?} (use --node hub for hub-local target)"),
                ));
            }
            return Err((
                StatusCode::NOT_FOUND,
                format!("unknown node {node_name:?}"),
            ));
        };

        let transport = entry.transport.load_full();
        match transport.as_ref() {
            NodeTransport::Uplink(Some(uplink)) => {
                if !uplink.tcp_targets.iter().any(|t| t == target) {
                    return Err((
                        StatusCode::FORBIDDEN,
                        format!("TCP target {target:?} is not allowlisted on node {node_name:?}"),
                    ));
                }
                let stream = timeout(Duration::from_secs(15), uplink.mux.open_tcp_stream(target))
                    .await
                    .map_err(|_| {
                        (
                            StatusCode::GATEWAY_TIMEOUT,
                            format!("timed out opening TCP target {target:?} on {node_name:?}"),
                        )
                    })?
                    .map_err(|e| (StatusCode::FORBIDDEN, format!("{e:#}")))?;
                Ok(Box::new(stream))
            }
            NodeTransport::Uplink(None) => Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("node {node_name:?} uplink is currently disconnected"),
            )),
            NodeTransport::Direct(_) => Err((
                StatusCode::FORBIDDEN,
                format!(
                    "TCP target {target:?} is not allowlisted for direct node {node_name:?}"
                ),
            )),
        }
    }

    fn online_node_entries(&self) -> Vec<Arc<NodeEntry>> {
        let mut out: Vec<Arc<NodeEntry>> = self
            .nodes
            .iter()
            .filter_map(|item| {
                let entry = item.value();
                if entry.snapshot.load().online() {
                    Some(entry.clone())
                } else {
                    None
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    async fn invoke_node_json<T: serde::de::DeserializeOwned>(
        &self,
        entry: &Arc<NodeEntry>,
        method: Method,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<T> {
        self.invoke_node_json_typed(entry, method, path, None, body)
            .await
    }

    async fn invoke_node_json_typed<T: serde::de::DeserializeOwned>(
        &self,
        entry: &Arc<NodeEntry>,
        method: Method,
        path: &str,
        content_type: Option<&str>,
        body: Option<Bytes>,
    ) -> Result<T> {
        let transport = entry.transport.load_full();
        match transport.as_ref() {
            NodeTransport::Direct(direct) => {
                let url = format!("{}{path}", direct.base_url);
                let req_method = reqwest::Method::from_bytes(method.as_str().as_bytes())?;
                let mut req = direct.ctrl_client.request(req_method, &url);
                if let Some(tok) = &direct.token {
                    req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
                }
                if let Some(ct) = content_type {
                    req = req.header(reqwest::header::CONTENT_TYPE, ct);
                }
                if let Some(b) = body {
                    req = req.body(b);
                }
                let resp = timeout(CTRL_FORWARD_TIMEOUT, req.send())
                    .await
                    .map_err(|_| anyhow!("{method} {path} timed out"))??;
                let status = resp.status();
                if !status.is_success() {
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("HTTP {status}: {txt}");
                }
                resp.json::<T>().await.context("invalid JSON response")
            }
            NodeTransport::Uplink(Some(uplink)) => {
                let has_body = body.as_ref().is_some_and(|b| !b.is_empty());
                let mut headers = Vec::new();
                if let Some(tok) = &self.windowd_token {
                    headers.push(("authorization".to_string(), format!("Bearer {tok}")));
                }
                if let Some(ct) = content_type {
                    headers.push(("content-type".to_string(), ct.to_string()));
                }
                let head = MuxHttpRequestHead {
                    method: method.as_str().to_string(),
                    path_and_query: path.to_string(),
                    headers,
                    has_body,
                };
                let (mut writer, resp_rx, mut reader) = uplink.mux.open_http_request(&head).await?;
                if let Some(b) = body
                    && !b.is_empty()
                {
                    writer.write_chunk(b).await?;
                }
                writer.finish().await?;

                let resp_head = timeout(CTRL_FORWARD_TIMEOUT, resp_rx)
                    .await
                    .map_err(|_| anyhow!("uplink {method} {path} timed out"))?
                    .map_err(|_| anyhow!("uplink response channel closed"))??;
                let mut buf = Vec::new();
                if resp_head.has_body {
                    while let Some(chunk) = reader.next_chunk().await? {
                        buf.extend_from_slice(&chunk);
                    }
                } else {
                    reader.mark_empty_eof();
                }
                if !(200..300).contains(&resp_head.status) {
                    bail!(
                        "HTTP {}: {}",
                        resp_head.status,
                        String::from_utf8_lossy(&buf)
                    );
                }
                serde_json::from_slice::<T>(&buf).context("invalid uplink JSON response")
            }
            NodeTransport::Uplink(None) => bail!("uplink disconnected"),
        }
    }
}

fn nudge_probe_if_direct(entry: &Arc<NodeEntry>) {
    if let NodeTransport::Direct(d) = entry.transport.load().as_ref() {
        d.probe_nudge.notify_one();
    }
}

fn collect_broadcast<T>(
    outcomes: Vec<(String, Result<T>, u64)>,
) -> ClusterBroadcastResponse<T> {
    let total_targeted = outcomes.len();
    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut results = BTreeMap::new();
    for (name, res, rtt_ms) in outcomes {
        match res {
            Ok(val) => {
                succeeded += 1;
                results.insert(
                    name,
                    NodeBroadcastOutcome {
                        ok: true,
                        rtt_ms,
                        result: Some(val),
                        error: None,
                    },
                );
            }
            Err(e) => {
                failed += 1;
                results.insert(
                    name,
                    NodeBroadcastOutcome {
                        ok: false,
                        rtt_ms,
                        result: None,
                        error: Some(format!("{e:#}")),
                    },
                );
            }
        }
    }
    ClusterBroadcastResponse {
        total_targeted,
        succeeded,
        failed,
        results,
    }
}

fn matches_uplink_session(transport: &NodeTransport, session_id: u64) -> bool {
    matches!(
        transport,
        NodeTransport::Uplink(Some(u)) if u.session_id == session_id
    )
}

fn update_ewma(prev: Option<f64>, sample: f64) -> f64 {
    match prev {
        Some(p) => EWMA_ALPHA * sample + (1.0 - EWMA_ALPHA) * p,
        None => sample,
    }
}

/// Supervised per-node actor loop: probes `/health` and `/status`, drives the
/// `Up` / `Degraded` / `Quarantined` FSM with exponential backoff, and publishes lock-free
/// immutable snapshots into `entry.snapshot`.
async fn run_direct_node_actor(
    entry: Arc<NodeEntry>,
    direct: DirectTransport,
    policy: ProbePolicy,
    cancel: CancellationToken,
) {
    loop {
        if cancel.is_cancelled() {
            break;
        }
        // Only continue probing while this entry is still in Direct mode (not overridden by an uplink).
        if !matches!(entry.transport.load().as_ref(), NodeTransport::Direct(_)) {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(policy.probe_interval) => continue,
            }
        }

        let t0 = Instant::now();
        let probe_res = probe_direct_once(&direct).await;
        let sample_ms = t0.elapsed().as_secs_f64() * 1000.0;

        let prev = entry.snapshot.load();
        let next_sleep = match probe_res {
            Ok((health, status)) => {
                if prev.state != NodeHealthState::Up {
                    info!(
                        node = %entry.name,
                        prev_state = ?prev.state,
                        rtt_ms = format_args!("{sample_ms:.1}"),
                        "direct peer healthy -> Up"
                    );
                }
                let next = NodeSnapshot {
                    mode: NodeMode::Direct,
                    state: NodeHealthState::Up,
                    rtt_ms: Some(update_ewma(prev.rtt_ms, sample_ms)),
                    consecutive_failures: 0,
                    last_ok_at: Some(Instant::now()),
                    last_error: None,
                    tcp_targets: prev.tcp_targets.clone(),
                    health: Some(health),
                    status: Some(status),
                };
                entry.snapshot.store(Arc::new(next));
                policy.probe_interval
            }
            Err(err) => {
                let failures = prev.consecutive_failures.saturating_add(1);
                let new_state = if failures >= policy.quarantine_threshold {
                    NodeHealthState::Quarantined
                } else {
                    NodeHealthState::Degraded
                };
                if new_state != prev.state {
                    warn!(
                        node = %entry.name,
                        prev_state = ?prev.state,
                        new_state = ?new_state,
                        failures,
                        error = %err,
                        "direct peer health state transition"
                    );
                } else {
                    debug!(node = %entry.name, failures, error = %err, "direct peer probe failed");
                }
                let next = NodeSnapshot {
                    mode: NodeMode::Direct,
                    state: new_state,
                    rtt_ms: prev.rtt_ms,
                    consecutive_failures: failures,
                    last_ok_at: prev.last_ok_at,
                    last_error: Some(format!("{err:#}")),
                    tcp_targets: prev.tcp_targets.clone(),
                    health: prev.health.clone(),
                    status: prev.status.clone(),
                };
                entry.snapshot.store(Arc::new(next));

                let shift = failures.saturating_sub(1).min(8);
                let factor = 1u32 << shift;
                policy
                    .backoff_base
                    .saturating_mul(factor)
                    .min(policy.backoff_max)
            }
        };

        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = direct.probe_nudge.notified() => {}
            _ = tokio::time::sleep(next_sleep) => {}
        }
    }
}

async fn probe_direct_once(direct: &DirectTransport) -> Result<(HealthResponse, StatusResponse)> {
    let health_url = format!("{}/health", direct.base_url);
    let mut h_req = direct.ctrl_client.get(&health_url);
    if let Some(tok) = &direct.token {
        h_req = h_req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let h_resp = h_req.send().await.context("GET /health transport error")?;
    if !h_resp.status().is_success() {
        bail!("GET /health returned HTTP {}", h_resp.status());
    }
    let health: HealthResponse = h_resp.json().await.context("invalid /health JSON")?;

    let status_url = format!("{}/status", direct.base_url);
    let mut s_req = direct.ctrl_client.get(&status_url);
    if let Some(tok) = &direct.token {
        s_req = s_req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let s_resp = s_req.send().await.context("GET /status transport error")?;
    if !s_resp.status().is_success() {
        bail!("GET /status returned HTTP {}", s_resp.status());
    }
    let status: StatusResponse = s_resp.json().await.context("invalid /status JSON")?;
    Ok((health, status))
}

async fn forward_direct_http(
    direct: &DirectTransport,
    method: Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let url = format!("{}{path_and_query}", direct.base_url);
    let is_piece_stream = path_and_query.starts_with("/piece/");
    let client = if is_piece_stream {
        &direct.stream_client
    } else {
        &direct.ctrl_client
    };
    let req_method = reqwest::Method::from_bytes(method.as_str().as_bytes())?;
    let mut req = client.request(req_method, &url);

    let mut saw_auth = false;
    for (name, val) in headers {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        if name == header::AUTHORIZATION {
            saw_auth = true;
        }
        req = req.header(name.as_str(), val.as_bytes());
    }
    if !saw_auth
        && let Some(tok) = &direct.token
    {
        req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }

    if !matches!(method, Method::GET | Method::HEAD) {
        let stream = body.into_data_stream();
        req = req.body(reqwest::Body::wrap_stream(stream));
    }

    let upstream = req.send().await.context("upstream direct send failed")?;
    let status = StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(StatusCode::BAD_GATEWAY);

    let mut builder = Response::builder().status(status);
    for (name, val) in upstream.headers() {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(name.as_str().as_bytes()),
            HeaderValue::from_bytes(val.as_bytes()),
        ) {
            builder = builder.header(hn, hv);
        }
    }

    let byte_stream = upstream
        .bytes_stream()
        .map(|item| item.map_err(|e| std::io::Error::other(format!("upstream stream error: {e}"))));
    builder
        .body(Body::from_stream(byte_stream))
        .context("failed to build forwarded direct response")
}

async fn forward_uplink_http(
    mux: &MuxHandle,
    fallback_windowd_token: Option<&str>,
    method: Method,
    path_and_query: String,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let mut forwarded_headers = Vec::new();
    let mut saw_auth = false;
    for (name, val) in headers {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        if name == header::AUTHORIZATION {
            saw_auth = true;
        }
        if let Ok(v) = val.to_str() {
            forwarded_headers.push((name.as_str().to_string(), v.to_string()));
        }
    }
    if !saw_auth
        && let Some(tok) = fallback_windowd_token
    {
        forwarded_headers.push(("authorization".to_string(), format!("Bearer {tok}")));
    }

    let has_body = !matches!(method, Method::GET | Method::HEAD);
    let head = MuxHttpRequestHead {
        method: method.as_str().to_string(),
        path_and_query,
        headers: forwarded_headers,
        has_body,
    };

    let (mut writer, resp_rx, mut reader) = mux.open_http_request(&head).await?;

    if has_body {
        tokio::spawn(async move {
            let mut data_stream = body.into_data_stream();
            while let Some(item) = data_stream.next().await {
                match item {
                    Ok(chunk) if !chunk.is_empty() => {
                        if writer.write_chunk(chunk).await.is_err() {
                            return;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        writer.reset(&format!("request body read error: {e}")).await;
                        return;
                    }
                }
            }
            let _ = writer.finish().await;
        });
    } else {
        writer.finish().await?;
    }

    let resp_head = timeout(RESP_HEAD_TIMEOUT, resp_rx)
        .await
        .map_err(|_| anyhow!("timed out waiting for uplink HTTP response headers"))?
        .map_err(|_| anyhow!("uplink mux closed while awaiting HTTP response headers"))??;

    let status = StatusCode::from_u16(resp_head.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    for (k, v) in &resp_head.headers {
        if is_hop_by_hop_header(k) {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            builder = builder.header(hn, hv);
        }
    }

    if !resp_head.has_body {
        reader.mark_empty_eof();
        return builder
            .body(Body::empty())
            .context("failed to build empty uplink response");
    }

    let stream = mux_reader_into_stream(reader);
    builder
        .body(Body::from_stream(stream))
        .context("failed to build streaming uplink response")
}

fn mux_reader_into_stream(
    reader: MuxStreamReader,
) -> Pin<Box<dyn futures::Stream<Item = std::io::Result<Bytes>> + Send>> {
    Box::pin(futures::stream::unfold(reader, |mut r| async move {
        match r.next_chunk().await {
            Ok(Some(chunk)) => Some((Ok(chunk), r)),
            Ok(None) => None,
            Err(e) => Some((Err(e), r)),
        }
    }))
}

pub fn is_hop_by_hop_header(lower_or_any: &str) -> bool {
    lower_or_any.eq_ignore_ascii_case("connection")
        || lower_or_any.eq_ignore_ascii_case("keep-alive")
        || lower_or_any.eq_ignore_ascii_case("proxy-authenticate")
        || lower_or_any.eq_ignore_ascii_case("proxy-authorization")
        || lower_or_any.eq_ignore_ascii_case("te")
        || lower_or_any.eq_ignore_ascii_case("trailer")
        || lower_or_any.eq_ignore_ascii_case("transfer-encoding")
        || lower_or_any.eq_ignore_ascii_case("upgrade")
        || lower_or_any.eq_ignore_ascii_case("host")
}

pub fn build_peer_http_client(
    base_url: &str,
    proxy_url: Option<&str>,
    cookie: Option<&str>,
    req_timeout: Option<Duration>,
) -> Result<Client> {
    cookie_tls::ensure_crypto_provider();
    let mut builder = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(30));

    if let Some(t) = req_timeout {
        builder = builder.timeout(t);
    }
    if let Some(p) = proxy_url {
        let proxy = Proxy::all(p)
            .with_context(|| format!("invalid proxy URL {p:?}"))?
            .no_proxy(None);
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }
    if base_url.starts_with("https://")
        && let Some(c) = cookie
    {
        let tls_cfg = cookie_tls::client_config(c)?;
        builder = builder.tls_backend_preconfigured(tls_cfg);
    }
    builder.build().context("failed to build reqwest client")
}

#[cfg(test)]
mod tests {
    use super::{DirectPeerSpec, parse_tcp_allow_entry};

    #[test]
    fn parses_direct_peer_specs_with_optional_proxy() {
        let p1 = DirectPeerSpec::parse("hub-1=http://127.0.0.1:65225", Some("tok")).unwrap();
        assert_eq!(p1.name, "hub-1");
        assert_eq!(p1.base_url, "http://127.0.0.1:65225");
        assert_eq!(p1.proxy, None);
        assert_eq!(p1.token.as_deref(), Some("tok"));

        let p2 = DirectPeerSpec::parse(
            "worker-1=https://198.51.100.11:65225/@socks5h://127.0.0.1:1080",
            None,
        )
        .unwrap();
        assert_eq!(p2.name, "worker-1");
        assert_eq!(p2.base_url, "https://198.51.100.11:65225");
        assert_eq!(p2.proxy.as_deref(), Some("socks5h://127.0.0.1:1080"));

        assert!(DirectPeerSpec::parse("bad-spec", None).is_err());
        assert!(DirectPeerSpec::parse("x=ftp://1.2.3.4:21", None).is_err());
    }

    #[test]
    fn parses_tcp_allow_entries() {
        let (node, target, addr) = parse_tcp_allow_entry("ssh=127.0.0.1:22").unwrap();
        assert_eq!(node, None);
        assert_eq!(target, "ssh");
        assert_eq!(addr, "127.0.0.1:22");

        let (node2, target2, addr2) = parse_tcp_allow_entry("worker-4:ssh=203.0.113.14:2222").unwrap();
        assert_eq!(node2.as_deref(), Some("worker-4"));
        assert_eq!(target2, "ssh");
        assert_eq!(addr2, "203.0.113.14:2222");

        assert!(parse_tcp_allow_entry("ssh=invalid_no_port").is_err());
    }
}
