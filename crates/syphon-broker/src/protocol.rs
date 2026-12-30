use serde::{Deserialize, Serialize};
pub use syphon_common::api::{
    ClusterBroadcastResponse, ClusterNodeInfo, ClusterResponse, HubHealthResponse,
    NodeBroadcastOutcome, NodeHealthState, NodeMode,
};
use syphon_common::api::{HealthResponse, StatusResponse};

pub const UPGRADE_MUX_PROTOCOL: &str = "syphon-broker-mux/1";
pub const UPGRADE_TCP_PROTOCOL: &str = "syphon-broker-tcp/1";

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
