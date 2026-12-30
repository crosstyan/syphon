use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bt_broker::agent::{AgentConfig, run_agent};
use bt_broker::cookie_tls;
use bt_broker::hub::{HubConfig, run_hub};
use bt_broker::proxy_tcp::{ProxyTcpConfig, run_proxy_tcp_stdio};
use bt_broker::registry::{DirectPeerSpec, ProbePolicy, parse_tcp_allow_entry};
use clap::{Parser, Subcommand, ValueEnum};
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum LogFormat {
    Compact,
    Json,
}

#[derive(Debug, Parser)]
#[command(
    name = "bt-broker",
    about = "OTP-inspired cookie-mTLS cluster hub, reverse agent uplink & forwarder for bt-windowd"
)]
struct Cli {
    /// Log output format.
    #[arg(long, value_enum, default_value_t = LogFormat::Compact)]
    log_format: LogFormat,

    /// Tokio runtime worker threads (1 keeps RSS minimal on 419 MB Alpine boxes).
    #[arg(long, default_value_t = 1)]
    worker_threads: usize,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the supervised cluster hub & drop-in bt-windowd forwarder.
    Hub {
        /// Listen socket address for cookie-mTLS (or plain HTTP with --insecure-http).
        #[arg(long, default_value = "0.0.0.0:65226")]
        listen: SocketAddr,

        /// Shared cluster cookie secret (falls back to BT_CLUSTER_COOKIE, then BT_WINDOWD_TOKEN).
        #[arg(long)]
        cookie: Option<String>,

        /// Optional downstream Bearer token for bt-windowd peers (defaults to BT_WINDOWD_TOKEN).
        #[arg(long, env = "BT_WINDOWD_TOKEN")]
        windowd_token: Option<String>,

        /// Disable cookie-mTLS and serve plain HTTP (for trusted loopback / local tunnel testing).
        #[arg(long, default_value_t = false)]
        insecure_http: bool,

        /// Static/direct peer specs: `name=http(s)://host:65225[@proxy|@none]`, repeatable.
        #[arg(long = "peer")]
        peers: Vec<String>,

        /// Hub-side TCP forwarding allowlist (`[node:]target=host:port`), repeatable.
        #[arg(long = "tcp-allow")]
        tcp_allow: Vec<String>,

        /// Direct peer health probe interval in milliseconds.
        #[arg(long, default_value_t = 5000)]
        probe_interval_ms: u64,
    },

    /// Run an outbound reverse uplink agent connecting a loopback-bound bt-windowd to a hub.
    Agent {
        /// Hub `host:port` or `https://host:port` endpoint.
        #[arg(long)]
        hub: String,

        /// Unique node name registered in the hub's cluster table (e.g. `worker-2`, `worker-3`).
        #[arg(long)]
        name: String,

        /// Local bt-windowd base URL (keep bt-windowd bound strictly to 127.0.0.1:65225).
        #[arg(long, default_value = "http://127.0.0.1:65225")]
        local: String,

        /// Shared cluster cookie secret (falls back to BT_CLUSTER_COOKIE, then BT_WINDOWD_TOKEN).
        #[arg(long)]
        cookie: Option<String>,

        /// Optional Bearer token required by local bt-windowd.
        #[arg(long, env = "BT_WINDOWD_TOKEN")]
        windowd_token: Option<String>,

        /// Use plain HTTP uplink instead of cookie-mTLS (only when hub runs --insecure-http).
        #[arg(long, default_value_t = false)]
        insecure_http: bool,

        /// Optional SOCKS5 proxy (`host:port` or `socks5h://host:port`) to reach the hub.
        #[arg(long)]
        socks5: Option<String>,

        /// Allowlisted local TCP targets reachable via `bt-broker proxy-tcp` (`name=127.0.0.1:22`).
        #[arg(long = "tcp-allow")]
        tcp_allow: Vec<String>,

        /// Status push heartbeat interval in milliseconds.
        #[arg(long, default_value_t = 5000)]
        heartbeat_ms: u64,
    },

    /// Authenticate to a hub and pipe stdin/stdout to a node's allowlisted TCP target (SSH ProxyCommand).
    ProxyTcp {
        /// Hub `host:port` or `https://host:port` endpoint.
        #[arg(long)]
        hub: String,

        /// Target node name registered on the hub (or `hub` for hub-local targets).
        #[arg(long)]
        node: String,

        /// Target service name allowlisted via `--tcp-allow` (e.g. `ssh`).
        #[arg(long)]
        target: String,

        /// Shared cluster cookie secret (falls back to BT_CLUSTER_COOKIE, then BT_WINDOWD_TOKEN).
        #[arg(long)]
        cookie: Option<String>,

        /// Use plain HTTP instead of cookie-mTLS (only when hub runs --insecure-http).
        #[arg(long, default_value_t = false)]
        insecure_http: bool,

        /// Optional SOCKS5 proxy (`127.0.0.1:1080` / `socks5h://127.0.0.1:1080`) to reach the hub.
        #[arg(long)]
        socks5: Option<String>,
    },
}

fn init_logging(format: LogFormat, quiet_stdio_proxy: bool) {
    let default_directive = if quiet_stdio_proxy {
        "bt_broker=error"
    } else {
        "bt_broker=info"
    };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_directive));
    match format {
        LogFormat::Compact => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_env_filter(filter)
                .compact()
                .init();
        }
        LogFormat::Json => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_env_filter(filter)
                .json()
                .init();
        }
    }
}

fn main() -> Result<()> {
    // Scrub ambient shell proxy vars so explicit --socks5 / direct DC-to-DC sockets are deterministic.
    for key in [
        "http_proxy",
        "HTTP_PROXY",
        "https_proxy",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
        "no_proxy",
        "NO_PROXY",
    ] {
        // SAFETY: single-threaded process startup before Tokio runtime creation.
        unsafe {
            std::env::remove_var(key);
        }
    }

    cookie_tls::ensure_crypto_provider();
    let cli = Cli::parse();
    let is_proxy_tcp = matches!(cli.cmd, Command::ProxyTcp { .. });
    init_logging(cli.log_format, is_proxy_tcp);

    let threads = cli.worker_threads.max(1);
    let rt = if threads == 1 {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("failed to build current_thread tokio runtime")?
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .max_blocking_threads(8)
            .enable_all()
            .build()
            .context("failed to build multi_thread tokio runtime")?
    };

    rt.block_on(async_main(cli.cmd))
}

async fn async_main(cmd: Command) -> Result<()> {
    match cmd {
        Command::Hub {
            listen,
            cookie,
            windowd_token,
            insecure_http,
            peers,
            tcp_allow,
            probe_interval_ms,
        } => {
            let resolved_cookie = cookie_tls::resolve_cookie(cookie.as_deref());
            let clean_win_tok = windowd_token.filter(|s| !s.trim().is_empty());
            let mut parsed_peers = Vec::with_capacity(peers.len());
            for raw in &peers {
                parsed_peers.push(DirectPeerSpec::parse(
                    raw,
                    clean_win_tok.as_deref(),
                )?);
            }
            let mut allow_map = HashMap::new();
            for raw in &tcp_allow {
                let (node_opt, target, addr) = parse_tcp_allow_entry(raw)?;
                allow_map.insert((node_opt, target), addr);
            }
            let policy = ProbePolicy {
                probe_interval: Duration::from_millis(probe_interval_ms.max(100)),
                ..ProbePolicy::default()
            };
            let cfg = HubConfig {
                listen,
                cookie: resolved_cookie,
                insecure_http,
                windowd_token: clean_win_tok,
                peers: parsed_peers,
                tcp_allow: allow_map,
                probe_policy: policy,
            };

            let cancel = spawn_shutdown_watcher();
            run_hub(cfg, cancel).await
        }

        Command::Agent {
            hub,
            name,
            local,
            cookie,
            windowd_token,
            insecure_http,
            socks5,
            tcp_allow,
            heartbeat_ms,
        } => {
            let resolved_cookie = cookie_tls::resolve_cookie(cookie.as_deref());
            let mut allow_map = HashMap::new();
            for raw in &tcp_allow {
                let (node_opt, target, addr) = parse_tcp_allow_entry(raw)?;
                if node_opt.is_some() {
                    bail!(
                        "agent --tcp-allow {raw:?} should be target=host:port (without node: prefix)"
                    );
                }
                allow_map.insert(target, addr);
            }
            let cfg = AgentConfig {
                hub,
                name: name.trim().to_string(),
                local_windowd: local,
                cookie: resolved_cookie,
                insecure_http,
                windowd_token: windowd_token.filter(|s| !s.trim().is_empty()),
                socks5,
                tcp_allow: allow_map,
                heartbeat_interval: Duration::from_millis(heartbeat_ms.max(200)),
            };

            let cancel = spawn_shutdown_watcher();
            run_agent(cfg, cancel).await
        }

        Command::ProxyTcp {
            hub,
            node,
            target,
            cookie,
            insecure_http,
            socks5,
        } => {
            let resolved_cookie = cookie_tls::resolve_cookie(cookie.as_deref());
            let cfg = ProxyTcpConfig {
                hub,
                node,
                target,
                cookie: resolved_cookie,
                insecure_http,
                socks5,
            };
            run_proxy_tcp_stdio(cfg).await
        }
    }
}

fn spawn_shutdown_watcher() -> CancellationToken {
    let cancel = CancellationToken::new();
    let sig_cancel = cancel.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("shutdown signal received");
        sig_cancel.cancel();
    });
    cancel
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
