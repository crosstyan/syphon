use anyhow::Result;
use tokio::io::AsyncWriteExt;

use crate::agent::{ParsedHubEndpoint, connect_hub_transport, perform_client_upgrade};
use crate::protocol::UPGRADE_TCP_PROTOCOL;

#[derive(Debug, Clone)]
pub struct ProxyTcpConfig {
    pub hub: String,
    pub node: String,
    pub target: String,
    pub cookie: Option<String>,
    pub insecure_http: bool,
    pub socks5: Option<String>,
}

/// Establish an authenticated bidirectional TCP stream tunnel through `syphon-broker hub`
/// to `node`'s allowlisted `target` (e.g. `ssh` -> `127.0.0.1:22`).
pub async fn connect_tcp_tunnel(
    cfg: &ProxyTcpConfig,
) -> Result<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>> {
    let default_tls = !cfg.insecure_http;
    let endpoint = ParsedHubEndpoint::parse(&cfg.hub, default_tls)?;
    let raw_io =
        connect_hub_transport(&endpoint, cfg.cookie.as_deref(), cfg.socks5.as_deref()).await?;
    let bearer = if endpoint.use_tls {
        None
    } else {
        cfg.cookie.as_deref()
    };
    let path = format!(
        "/_tcp/{}/{}",
        urlencoding_path_segment(&cfg.node),
        urlencoding_path_segment(&cfg.target)
    );
    perform_client_upgrade(
        raw_io,
        &endpoint.authority,
        &path,
        UPGRADE_TCP_PROTOCOL,
        bearer,
    )
    .await
}

/// Pipe `stdin` <-> hub TCP tunnel <-> `stdout` cleanly for `ssh -o ProxyCommand='syphon-broker proxy-tcp ...'`.
pub async fn run_proxy_tcp_stdio(cfg: ProxyTcpConfig) -> Result<()> {
    let tunnel = connect_tcp_tunnel(&cfg).await?;
    let (mut remote_rd, mut remote_wr) = tokio::io::split(tunnel);
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let to_remote = async {
        let res = tokio::io::copy(&mut stdin, &mut remote_wr).await;
        let _ = remote_wr.shutdown().await;
        res
    };
    let from_remote = async {
        let res = tokio::io::copy(&mut remote_rd, &mut stdout).await;
        let _ = stdout.flush().await;
        res
    };

    tokio::select! {
        r1 = to_remote => { r1?; }
        r2 = from_remote => { r2?; }
    }
    Ok(())
}

fn urlencoding_path_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
