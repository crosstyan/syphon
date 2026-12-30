use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use librqbit::limits::LimitsConfig;
use librqbit::{
    ConnectionOptions, DhtSessionConfig, ListenerMode, ListenerOptions, PeerConnectionOptions,
    Session, SessionOptions,
};
use librqbit_core::hash_id::Id20;
use rand::RngExt;
use syphon_common::cookie_tls;
use syphon_windowd::server::{AppState, build_router, serve_on_listener};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum LogFormat {
    Compact,
    Json,
}

#[derive(Debug, Parser)]
#[command(
    name = "syphon-windowd",
    about = "Syphon fixed-slot NVMe BitTorrent window worker"
)]
struct Args {
    /// Loopback or WAN HTTP(S) API listen address.
    #[arg(long, default_value = "127.0.0.1:65225")]
    listen: SocketAddr,

    /// BitTorrent TCP+uTP+DHT listen port.
    #[arg(long, default_value_t = 6891)]
    bt_port: u16,

    /// Maximum number of piece slots kept on disk (disk cap = slots * piece_length).
    #[arg(long, default_value_t = 384)]
    slots: usize,

    /// Directory holding the fixed-size NVMe slot file.
    #[arg(long, default_value = "/srv/syphon")]
    cache_dir: PathBuf,

    /// State directory for DHT bootstrap table, accounting.json, and saved active.torrent.
    #[arg(long, default_value = "/var/lib/syphon-windowd")]
    state_dir: PathBuf,

    /// Optional .torrent file to load immediately on startup.
    #[arg(long)]
    torrent: Option<PathBuf>,

    /// Optional static Bearer auth token for API requests (also serves as fallback secret for --tls).
    #[arg(long, env = "SYPHON_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Serve the HTTP API over zero-CA Ed25519 cookie-mTLS (derived from --cookie / SYPHON_COOKIE / --token).
    #[arg(long, env = "SYPHON_WINDOWD_TLS", default_value_t = false)]
    tls: bool,

    /// Optional shared cluster cookie for --tls (falls back to SYPHON_COOKIE, --token, or SYPHON_TOKEN).
    #[arg(long, env = "SYPHON_COOKIE", hide_env_values = true)]
    cookie: Option<String>,

    /// Maximum concurrent peer connections per torrent.
    #[arg(long, default_value_t = 160)]
    peer_limit: usize,

    /// Outgoing peer TCP/uTP connect timeout in seconds (keep short to cycle dead DHT peers fast).
    #[arg(long, default_value_t = 3)]
    connect_timeout_sec: u64,

    /// Enable userspace uTP peer transport (off by default to avoid 1 MiB/vsock uTP RSS growth; UDP DHT stays active).
    #[arg(long, default_value_t = false)]
    enable_utp: bool,

    /// Upload rate cap in MiB/s (0 = unlimited). Free datacenter egress; conservative default 5 MiB/s (~18 GB/h).
    #[arg(long, default_value_t = 5)]
    max_upload_mib: u32,

    /// Immediately hole-punch pieces on /ack instead of keeping them in the lazy-LRU seeding window.
    #[arg(long, default_value_t = false)]
    no_retain_acked: bool,

    /// Allow loading private=1 torrents on a distributed worker (blocked by default for tracker anti-cheat safety).
    #[arg(long, default_value_t = false)]
    allow_private: bool,

    /// Disable DHT (useful for isolated local tests).
    #[arg(long, default_value_t = false)]
    disable_dht: bool,

    /// Disable trackers (useful for isolated local tests).
    #[arg(long, default_value_t = false)]
    disable_trackers: bool,

    /// Disable LSD multicast.
    #[arg(long, default_value_t = true)]
    disable_lsd: bool,

    /// Optional initial peer addresses (host:port), repeatable.
    #[arg(long = "initial-peer")]
    initial_peers: Vec<SocketAddr>,

    /// Force IPv4-only sockets.
    #[arg(long, default_value_t = false)]
    ipv4_only: bool,

    /// Number of Tokio worker threads (keep small on 1-vCPU / 512MB VMs).
    #[arg(long, default_value_t = 1)]
    worker_threads: usize,

    /// Log output format.
    #[arg(long, value_enum, default_value_t = LogFormat::Compact)]
    log_format: LogFormat,
}

fn init_logging(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("syphon_windowd=info,librqbit=warn"));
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

fn promote_env_alias(primary: &str, aliases: &[&str]) {
    if std::env::var_os(primary).is_some() {
        return;
    }
    for alias in aliases {
        if let Some(val) = std::env::var_os(alias)
            && !val.is_empty()
        {
            // SAFETY: called single-threaded at startup before Tokio runtime creation.
            unsafe {
                std::env::set_var(primary, val);
            }
            return;
        }
    }
}

fn main() -> Result<()> {
    // Install pure-Rust CryptoProvider for rustls (zero C / musl static safe).
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    promote_env_alias(
        "SYPHON_TOKEN",
        &["SYPHON_WINDOWD_TOKEN", "BT_WINDOWD_TOKEN"],
    );
    promote_env_alias(
        "SYPHON_COOKIE",
        &["SYPHON_CLUSTER_COOKIE", "BT_CLUSTER_COOKIE"],
    );
    promote_env_alias(
        "SYPHON_WINDOWD_TLS",
        &["SYPHON_TLS", "BT_WINDOWD_TLS", "BT_TLS"],
    );

    let args = Args::parse();
    init_logging(args.log_format);

    let worker_threads = args.worker_threads.max(1);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(32)
        .enable_all()
        .build()
        .context("failed to build tokio runtime")?;

    rt.block_on(async_main(args, worker_threads))
}

/// Generate a coherent qBittorrent 5.2.4 Azureus-style peer_id (`-qB5240-` + 12 URL-safe ASCII chars)
/// matching `client_name_and_version = "qBittorrent/5.2.4"` so PeerBanHelper/anti-cheat filters
/// never see a `-rQ` vs `qBittorrent` identity mismatch.
fn generate_qb_peer_id() -> Id20 {
    const PREFIX: &[u8; 8] = b"-qB5240-";
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-._~";
    let mut rng = rand::rng();
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(PREFIX);
    for b in &mut id[8..] {
        *b = ALPHABET[rng.random_range(0..ALPHABET.len())];
    }
    Id20::new(id)
}

async fn async_main(args: Args, worker_threads: usize) -> Result<()> {
    std::fs::create_dir_all(&args.cache_dir)
        .with_context(|| format!("failed to create cache_dir {}", args.cache_dir.display()))?;
    std::fs::create_dir_all(&args.state_dir)
        .with_context(|| format!("failed to create state_dir {}", args.state_dir.display()))?;

    let cancel = CancellationToken::new();

    let upload_bps = if args.max_upload_mib > 0 {
        NonZeroU32::new(args.max_upload_mib.saturating_mul(1024 * 1024))
    } else {
        None
    };

    let dht_cfg = if args.disable_dht {
        None
    } else {
        Some(DhtSessionConfig {
            port: Some(args.bt_port),
            persistence: None,
            ..Default::default()
        })
    };

    let bt_listen_addr: SocketAddr = if args.ipv4_only {
        (Ipv4Addr::UNSPECIFIED, args.bt_port).into()
    } else {
        (Ipv6Addr::UNSPECIFIED, args.bt_port).into()
    };

    let session_opts = SessionOptions {
        dht: dht_cfg,
        disable_trackers: args.disable_trackers,
        fastresume: false,
        persistence: None,
        listen: Some(ListenerOptions {
            mode: if args.enable_utp {
                ListenerMode::TcpAndUtp
            } else {
                ListenerMode::TcpOnly
            },
            listen_addr: bt_listen_addr,
            enable_upnp_port_forwarding: false,
            ipv4_only: args.ipv4_only,
            max_pending_incoming_handshake_checks: 64,
            ..Default::default()
        }),
        connect: Some(ConnectionOptions {
            enable_tcp: true,
            proxy_url: None,
            peer_opts: Some(PeerConnectionOptions {
                connect_timeout: Some(Duration::from_secs(args.connect_timeout_sec.max(1))),
                read_write_timeout: Some(Duration::from_secs(15)),
                ..Default::default()
            }),
        }),
        cancellation_token: Some(cancel.clone()),
        runtime_worker_threads: Some(worker_threads),
        ratelimits: LimitsConfig {
            upload_bps,
            download_bps: None,
        },
        peer_limit: Some(args.peer_limit),
        disable_local_service_discovery: args.disable_lsd,
        ipv4_only: args.ipv4_only,
        peer_id: Some(generate_qb_peer_id()),
        client_name_and_version: Some("qBittorrent/5.2.4".to_string()),
        ..Default::default()
    };

    let raw_token = args
        .token
        .clone()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let raw_cookie = args
        .cookie
        .clone()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let tls_cookie = if args.tls {
        let resolved = cookie_tls::resolve_cookie(raw_cookie.as_deref().or(raw_token.as_deref()))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "--tls requires --cookie (BT_CLUSTER_COOKIE) or --token (BT_WINDOWD_TOKEN) with at least {} characters",
                    cookie_tls::MIN_COOKIE_LEN
                )
            })?;
        cookie_tls::validate_cookie(&resolved)?;
        Some(resolved)
    } else {
        if args.listen.ip().is_unspecified() && raw_token.is_none() {
            bail!(
                "refusing to bind plaintext unauthenticated HTTP API on {}; enable --tls or set --token / bind loopback/wg0",
                args.listen
            );
        }
        None
    };

    // Under cookie-mTLS, the TLS handshake already enforces mutual possession of `tls_cookie`
    // before parsing any HTTP bytes; only require an additional HTTP Bearer token if `--token`
    // was explicitly configured to a secret distinct from `tls_cookie`.
    let effective_http_token = if let Some(ref c) = tls_cookie {
        raw_token.filter(|t| t != c)
    } else {
        raw_token
    };

    let session = Session::new_with_opts(args.cache_dir.clone(), session_opts)
        .await
        .context("failed to initialize librqbit session")?;

    let app_state = Arc::new(AppState::new(
        session,
        args.slots,
        !args.no_retain_acked,
        args.allow_private,
        args.cache_dir.clone(),
        args.state_dir.clone(),
        effective_http_token,
        args.peer_limit,
        args.initial_peers.clone(),
    ));

    if let Some(torrent_path) = &args.torrent {
        if torrent_path.exists() {
            let bytes = std::fs::read(torrent_path)
                .with_context(|| format!("failed to read {}", torrent_path.display()))?;
            app_state.load_torrent_bytes(bytes).await?;
        } else {
            warn!(
                path = %torrent_path.display(),
                "configured --torrent file does not exist yet; waiting for POST /torrent"
            );
        }
    } else {
        let saved_torrent = args.state_dir.join("active.torrent");
        if saved_torrent.exists() {
            match std::fs::read(&saved_torrent) {
                Ok(bytes) => match app_state.load_torrent_bytes(bytes).await {
                    Ok(h) => info!(
                        path = %saved_torrent.display(),
                        infohash = ?h.infohash,
                        "auto-loaded saved active.torrent on startup"
                    ),
                    Err(e) => {
                        warn!(
                            path = %saved_torrent.display(),
                            error = %e,
                            "saved active.torrent failed to load; removing stale copy and waiting for POST /torrent"
                        );
                        let _ = std::fs::remove_file(&saved_torrent);
                    }
                },
                Err(e) => warn!(
                    path = %saved_torrent.display(),
                    error = %e,
                    "could not read saved active.torrent"
                ),
            }
        }
    }

    let router = build_router(app_state.clone());
    let listener = tokio::net::TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("failed to bind HTTP API on {}", args.listen))?;

    info!(
        listen = %args.listen,
        tls = tls_cookie.is_some(),
        cookie_fp = tls_cookie
            .as_deref()
            .map(cookie_tls::cookie_fingerprint)
            .unwrap_or_else(|| "none".to_string()),
        bt_port = args.bt_port,
        slots = args.slots,
        cache_dir = %args.cache_dir.display(),
        "syphon-windowd listening"
    );

    let shutdown_cancel = cancel.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("shutdown signal received");
        shutdown_cancel.cancel();
    });

    let serve_res = serve_on_listener(listener, router, tls_cookie.as_deref(), cancel).await;

    app_state.flush_accounting().await;
    serve_res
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
