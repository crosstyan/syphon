use std::net::SocketAddr;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use syphon_wg_bridge::{ClientConfig, DEFAULT_MAX_CONNS, ServerConfig, run_client, run_server};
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
    name = "syphon-wg-bridge",
    about = "Syphon WireGuard UDP-over-SOCKS5-TCP bridge for unified L3 WireGuard overlays"
)]
struct Cli {
    #[arg(long, value_enum, default_value_t = LogFormat::Compact)]
    log_format: LogFormat,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run on home: accept local WireGuard UDP packets and tunnel them over SOCKS5 TCP to the WireGuard hub.
    Client {
        /// Local UDP address pointed to by wg0 Endpoint= (default 127.0.0.1:51820).
        #[arg(long, default_value = "127.0.0.1:51820")]
        listen_udp: SocketAddr,
        /// Remote server TCP address (as seen from the SOCKS5 exit, e.g. 127.0.0.1:51821 on the hub).
        #[arg(long, default_value = "127.0.0.1:51821")]
        remote: String,
        /// Optional SOCKS5 proxy (e.g. 127.0.0.1:1080). Omit for direct TCP.
        #[arg(long)]
        socks5: Option<SocketAddr>,
        /// Optional pre-shared authentication secret (enables WGB2 mutual HMAC-SHA256 handshake).
        #[arg(long, env = "SYPHON_WG_BRIDGE_TOKEN", hide_env_values = true)]
        token: Option<String>,
    },

    /// Run on the WireGuard hub: accept framed TCP tunnels and forward datagrams to local wg0 UDP.
    Server {
        /// Loopback TCP address for incoming framed sessions (default 127.0.0.1:51821).
        #[arg(long, default_value = "127.0.0.1:51821")]
        listen_tcp: SocketAddr,
        /// Local WireGuard ListenPort UDP target (default 127.0.0.1:51820).
        #[arg(long, default_value = "127.0.0.1:51820")]
        wg_udp: SocketAddr,
        /// Maximum concurrent TCP bridge connections (default 16).
        #[arg(long, default_value_t = DEFAULT_MAX_CONNS)]
        max_conns: usize,
        /// Optional pre-shared authentication secret (requires WGB2 mutual HMAC-SHA256 handshake).
        #[arg(long, env = "SYPHON_WG_BRIDGE_TOKEN", hide_env_values = true)]
        token: Option<String>,
    },
}

fn init_logging(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("syphon_wg_bridge=info"));
    match format {
        LogFormat::Compact => {
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .compact()
                .init();
        }
        LogFormat::Json => {
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .json()
                .init();
        }
    }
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

fn main() -> Result<()> {
    if std::env::var_os("SYPHON_WG_BRIDGE_TOKEN").is_none()
        && let Some(legacy) = std::env::var_os("BT_WG_BRIDGE_TOKEN")
        && !legacy.is_empty()
    {
        // SAFETY: single-threaded before Tokio runtime creation.
        unsafe {
            std::env::set_var("SYPHON_WG_BRIDGE_TOKEN", legacy);
        }
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async_main())
}

async fn async_main() -> Result<()> {
    let cli = Cli::parse();
    init_logging(cli.log_format);

    let cancel = CancellationToken::new();
    let sig_cancel = cancel.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("shutdown signal received");
        sig_cancel.cancel();
    });

    match cli.cmd {
        Command::Client {
            listen_udp,
            remote,
            socks5,
            token,
        } => {
            run_client(
                ClientConfig {
                    listen_udp,
                    remote,
                    socks5,
                    token: token.filter(|s| !s.is_empty()),
                },
                cancel,
            )
            .await
        }
        Command::Server {
            listen_tcp,
            wg_udp,
            max_conns,
            token,
        } => {
            run_server(
                ServerConfig {
                    listen_tcp,
                    wg_udp,
                    max_conns: max_conns.max(1),
                    token: token.filter(|s| !s.is_empty()),
                },
                cancel,
            )
            .await
        }
    }
}
