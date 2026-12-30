use std::net::SocketAddr;

use anyhow::Result;
use bt_wg_bridge::{ClientConfig, ServerConfig, run_client, run_server};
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
    name = "bt-wg-bridge",
    about = "Minimal WireGuard UDP-over-SOCKS5-TCP bridge for unified L3 WireGuard overlays"
)]
struct Cli {
    #[arg(long, value_enum, default_value_t = LogFormat::Compact)]
    log_format: LogFormat,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run on home: accept local WireGuard UDP packets and tunnel them over SOCKS5 TCP to the hub.
    Client {
        /// Local UDP address pointed to by wg0 Endpoint= (default 127.0.0.1:51820).
        #[arg(long, default_value = "127.0.0.1:51820")]
        listen_udp: SocketAddr,
        /// Remote server TCP address (as seen from the SOCKS5 exit, e.g. 127.0.0.1:51821 on legacy-hub).
        #[arg(long, default_value = "127.0.0.1:51821")]
        remote: String,
        /// Optional SOCKS5 proxy (e.g. 127.0.0.1:1080). Omit for direct TCP.
        #[arg(long)]
        socks5: Option<SocketAddr>,
    },

    /// Run on legacy-hub hub: accept framed TCP tunnels on loopback and forward datagrams to local wg0 UDP.
    Server {
        /// Loopback TCP address for incoming framed sessions (default 127.0.0.1:51821).
        #[arg(long, default_value = "127.0.0.1:51821")]
        listen_tcp: SocketAddr,
        /// Local WireGuard ListenPort UDP target (default 127.0.0.1:51820).
        #[arg(long, default_value = "127.0.0.1:51820")]
        wg_udp: SocketAddr,
    },
}

fn init_logging(format: LogFormat) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("bt_wg_bridge=info"));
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

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_logging(cli.log_format);

    let cancel = CancellationToken::new();
    let sig_cancel = cancel.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        info!("shutdown signal received");
        sig_cancel.cancel();
    });

    match cli.cmd {
        Command::Client {
            listen_udp,
            remote,
            socks5,
        } => {
            run_client(
                ClientConfig {
                    listen_udp,
                    remote,
                    socks5,
                },
                cancel,
            )
            .await
        }
        Command::Server { listen_tcp, wg_udp } => {
            run_server(ServerConfig { listen_tcp, wg_udp }, cancel).await
        }
    }
}
