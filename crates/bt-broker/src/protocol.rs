use std::collections::BTreeMap;

use bt_common::api::{HealthResponse, StatusResponse};
use serde::{Deserialize, Serialize};

pub const UPGRADE_MUX_PROTOCOL: &str = "bt-broker-mux/1";
pub const UPGRADE_TCP_PROTOCOL: &str = "bt-broker-tcp/1";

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentHello {
    pub name: String,
    #[serde(default)]
    pub tcp_targets: Vec<String>,
    pub health: Option<HealthResponse>,
    pub status: Option<StatusResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentHeartbeat {
    pub health: Option<HealthResponse>,
    pub status: Option<StatusResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuxHttpRequestHead {
    pub method: String,
    pub path_and_query: String,
    pub headers: Vec<(String, String)>,
    pub has_body: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuxHttpResponseHead {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub has_body: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuxTcpOpen {
    pub target: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuxTcpOpenAck {
    pub ok: bool,
    pub error: Option<String>,
}
