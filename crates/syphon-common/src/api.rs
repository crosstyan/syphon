use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HealthResponse {
    pub ok: bool,
    pub loaded: bool,
    pub infohash: Option<String>,
    pub num_pieces: u32,
    pub piece_length: u64,
    pub total_size: u64,
    #[serde(default)]
    pub engine_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusResponse {
    pub loaded: bool,
    pub infohash: Option<String>,
    pub slots_total: usize,
    pub slots_free: usize,
    pub slots_downloading: usize,
    pub slots_ready: usize,
    #[serde(default)]
    pub slots_seeding: usize,
    pub lease_queued: usize,
    pub ready_pieces: Vec<u32>,
    pub active_peers: usize,
    pub connecting_peers: usize,
    pub queued_peers: usize,
    pub seen_peers: usize,
    pub down_bps: u64,
    pub up_bps: u64,
    pub fetched_bytes: u64,
    pub uploaded_bytes: u64,
    #[serde(default)]
    pub lifetime_fetched_bytes: u64,
    #[serde(default)]
    pub lifetime_uploaded_bytes: u64,
    pub rss_bytes: u64,
    pub disk_free_bytes: u64,
    pub uptime_sec: u64,
    #[serde(default)]
    pub engine_error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LeaseRequest {
    #[serde(default)]
    pub add: Vec<u32>,
    #[serde(default)]
    pub cancel: Vec<u32>,
    #[serde(default)]
    pub seed_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseResponse {
    pub leased_total: usize,
    pub slots_free: usize,
    pub slots_downloading: usize,
    pub slots_ready: usize,
    #[serde(default)]
    pub slots_seeding: usize,
    pub lease_queued: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AckRequest {
    #[serde(default)]
    pub pieces: Vec<u32>,
    #[serde(default)]
    pub purge: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckResponse {
    pub acked: usize,
    pub deferred: usize,
    pub slots_free: usize,
    pub slots_downloading: usize,
    pub slots_ready: usize,
    #[serde(default)]
    pub slots_seeding: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PurgeRequest {
    #[serde(default)]
    pub include_active: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PurgeResponse {
    pub purged: usize,
    pub slots_free: usize,
    pub slots_seeding: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeMode {
    Direct,
    Uplink,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeHealthState {
    Up,
    Degraded,
    Quarantined,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterNodeInfo {
    pub name: String,
    pub mode: NodeMode,
    pub state: NodeHealthState,
    pub online: bool,
    pub rtt_ms: Option<f64>,
    pub consecutive_failures: u32,
    pub last_ok_age_ms: Option<u64>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub tcp_targets: Vec<String>,
    pub health: Option<HealthResponse>,
    pub status: Option<StatusResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterResponse {
    pub hub_uptime_sec: u64,
    pub total_nodes: usize,
    pub online_nodes: usize,
    pub nodes: Vec<ClusterNodeInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubHealthResponse {
    pub ok: bool,
    pub total_nodes: usize,
    pub online_nodes: usize,
    pub uptime_sec: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeBroadcastOutcome<T> {
    pub ok: bool,
    pub rtt_ms: u64,
    pub result: Option<T>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterBroadcastResponse<T> {
    pub total_targeted: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub results: BTreeMap<String, NodeBroadcastOutcome<T>>,
}
