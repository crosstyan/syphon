use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use syphon_common::torrent::{TorrentMeta, load_fastresume_bitfield};
use syphon_haul::box_client::{
    BoxClient, BoxClientTuning, BoxEndpointSpec, discover_broker_cluster_with_tuning,
    resolve_fleet_clients,
};
use syphon_haul::coordinator::{HaulConfig, HaulSummary, preflight_boxes, run_haul_prepared};
use syphon_haul::qb::QbClient;
use syphon_haul::state::StateJournal;
use syphon_haul::writer::DiskWriter;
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
    name = "syphon-haul",
    about = "Syphon distributed NVMe slot-cache seedbox coordinator and piece puller"
)]
struct Cli {
    #[arg(long, value_enum, default_value_t = LogFormat::Compact)]
    log_format: LogFormat,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Inspect torrent metadata, home .fastresume bitfield, state journal, and optional live qB piece states.
    Inspect {
        #[arg(long)]
        torrent: PathBuf,
        #[arg(long)]
        resume: Option<PathBuf>,
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long)]
        qb_url: Option<String>,
        #[arg(long, env = "SYPHON_QB_USER", default_value = "admin")]
        qb_user: String,
        #[arg(long, env = "SYPHON_QB_PASS", hide_env_values = true)]
        qb_pass: Option<String>,
    },

    /// Query live status of one or more remote syphon-windowd boxes or a syphon-broker cluster (and optional unified home + fleet ratio ledger).
    Status {
        /// Repeatable box spec: name=http(s)://host:65225[@proxy|@none]
        #[arg(long = "box", required_unless_present = "broker")]
        boxes: Vec<String>,
        /// Optional syphon-broker hub URL (e.g. https://198.51.100.10:65226[@proxy|@none]) to auto-discover cluster nodes.
        #[arg(long, env = "SYPHON_BROKER")]
        broker: Option<String>,
        /// Default SOCKS5/HTTP proxy (e.g. socks5h://127.0.0.1:1080; "none" or "direct" for direct connections).
        #[arg(
            long,
            env = "SYPHON_PROXY",
            default_value = "none",
            hide_env_values = true
        )]
        proxy: String,
        #[arg(long, env = "SYPHON_TOKEN", hide_env_values = true)]
        token: Option<String>,
        #[arg(long, env = "SYPHON_COOKIE", hide_env_values = true)]
        cookie: Option<String>,
        /// Optional .torrent file (used to compute effective ratio vs full torrent size).
        #[arg(long)]
        torrent: Option<PathBuf>,
        /// Optional home qB WebUI URL to include home upload/download in the combined ratio ledger.
        #[arg(long)]
        qb_url: Option<String>,
        #[arg(long, env = "SYPHON_QB_USER", default_value = "admin")]
        qb_user: String,
        #[arg(long, env = "SYPHON_QB_PASS", hide_env_values = true)]
        qb_pass: Option<String>,
    },

    /// Assign disjoint swarm-seeding piece windows across syphon-windowd boxes (0 relay data bytes), or --purge all slots.
    Seed {
        #[arg(long, required_unless_present = "purge")]
        torrent: Option<PathBuf>,
        /// Repeatable box spec: name=http(s)://host:65225[@proxy|@none]
        #[arg(long = "box", required_unless_present = "broker")]
        boxes: Vec<String>,
        /// Optional syphon-broker hub URL (e.g. https://198.51.100.10:65226[@proxy|@none]) to auto-discover cluster nodes.
        #[arg(long, env = "SYPHON_BROKER")]
        broker: Option<String>,
        /// Default SOCKS5/HTTP proxy (e.g. socks5h://127.0.0.1:1080; "none" or "direct" for direct connections).
        #[arg(
            long,
            env = "SYPHON_PROXY",
            default_value = "none",
            hide_env_values = true
        )]
        proxy: String,
        #[arg(long, env = "SYPHON_TOKEN", hide_env_values = true)]
        token: Option<String>,
        #[arg(long, env = "SYPHON_COOKIE", hide_env_values = true)]
        cookie: Option<String>,
        /// Pieces to lease per box (defaults to slot_pct% of each box's slots_total).
        #[arg(long)]
        slots_per_box: Option<usize>,
        /// Percentage of each box's slots_total to assign when --slots-per-box is omitted (1..=100).
        #[arg(long, default_value_t = 100)]
        slot_pct: u8,
        /// Shuffle piece assignment instead of contiguous disjoint shards.
        #[arg(long, default_value_t = false)]
        shuffle: bool,
        /// Cancel active leases and evict/hole-punch all slots (include_active=true) on the target boxes.
        #[arg(long, default_value_t = false)]
        purge: bool,
    },

    /// Run the distributed coordinator + puller loop across one or more syphon-windowd boxes or a syphon-broker cluster.
    Run {
        #[arg(long)]
        torrent: PathBuf,
        #[arg(long)]
        resume: Option<PathBuf>,
        #[arg(long)]
        dest: PathBuf,
        #[arg(long, default_value = "syphon-haul-state.json")]
        state: PathBuf,
        /// Repeatable box spec: name=http(s)://host:65225[@proxy|@none]
        #[arg(long = "box", required_unless_present = "broker")]
        boxes: Vec<String>,
        /// Optional syphon-broker hub URL (e.g. https://198.51.100.10:65226[@proxy|@none]) to auto-discover cluster nodes.
        #[arg(long, env = "SYPHON_BROKER")]
        broker: Option<String>,
        /// Default SOCKS5/HTTP proxy (e.g. socks5h://127.0.0.1:1080; "none" or "direct" for direct connections).
        #[arg(
            long,
            env = "SYPHON_PROXY",
            default_value = "none",
            hide_env_values = true
        )]
        proxy: String,
        #[arg(long, env = "SYPHON_TOKEN", hide_env_values = true)]
        token: Option<String>,
        #[arg(long, env = "SYPHON_COOKIE", hide_env_values = true)]
        cookie: Option<String>,
        /// Target active leased pieces per box (capped by box slots_total).
        #[arg(long, default_value_t = 224)]
        lease_target: usize,
        /// Concurrent HTTP piece pull workers per box.
        #[arg(long, default_value_t = 3)]
        workers_per_box: usize,
        /// Status poll interval in milliseconds.
        #[arg(long, default_value_t = 1500)]
        poll_ms: u64,
        /// Optional cap on number of verified pieces to pull in this run (for smoke testing).
        #[arg(long)]
        limit_pieces: Option<usize>,
        /// Optional cap in GiB to pull in this run.
        #[arg(long)]
        limit_gib: Option<f64>,
        /// Create missing parent directories and sparse destination files on write (default: true).
        #[arg(long, default_value_t = true)]
        create_missing: bool,
        /// Disable automatic creation of missing destination files/directories.
        #[arg(long, default_value_t = false)]
        no_create_missing: bool,
        /// Optional home qBittorrent WebUI URL (e.g. http://127.0.0.1:8080).
        #[arg(long)]
        qb_url: Option<String>,
        #[arg(long, env = "SYPHON_QB_USER", default_value = "admin")]
        qb_user: String,
        #[arg(long, env = "SYPHON_QB_PASS", hide_env_values = true)]
        qb_pass: Option<String>,
        /// Pause the torrent in home qB during haul (default behavior when --qb-url is set; kept for backward compatibility).
        #[arg(long, default_value_t = false, conflicts_with = "no_pause_home_qb")]
        pause_home_qb: bool,
        /// Opt out of automatically pausing home qB during haul when --qb-url is set.
        #[arg(long, default_value_t = false)]
        no_pause_home_qb: bool,
        /// When 100% of pieces are verified, pause home qB and run force recheck.
        #[arg(long, default_value_t = false)]
        finalize_qb: bool,
        /// After 100% completion and verified final qB recheck (implies --finalize-qb), start/resume seeding in home qB.
        #[arg(long, default_value_t = false)]
        resume_qb: bool,
    },

    /// Verify a range of local pieces on disk against the .torrent SHA-1 hashes.
    VerifyLocal {
        #[arg(long)]
        torrent: PathBuf,
        #[arg(long)]
        dest: PathBuf,
        #[arg(long, default_value_t = 0)]
        start: u32,
        #[arg(long)]
        count: Option<u32>,
    },
}

fn init_logging(format: LogFormat) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("syphon_haul=info"));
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

fn main() -> Result<()> {
    // Scrub ambient shell proxy vars before spawning any threads so --proxy / @none / qB WebUI
    // routing is 100% deterministic and never hijacked by http_proxy/NO_PROXY.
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
        // SAFETY: called single-threaded at process start before Tokio runtime creation.
        unsafe {
            std::env::remove_var(key);
        }
    }

    let promote_alias = |primary: &str, aliases: &[&str]| {
        if std::env::var_os(primary).is_some() {
            return;
        }
        for alias in aliases {
            if let Some(val) = std::env::var_os(alias)
                && !val.is_empty()
            {
                // SAFETY: called single-threaded at process start before Tokio runtime creation.
                unsafe {
                    std::env::set_var(primary, val);
                }
                return;
            }
        }
    };

    promote_alias(
        "SYPHON_PROXY",
        &["SYPHON_HAUL_PROXY", "BT_HAUL_PROXY", "BT_PROXY"],
    );
    promote_alias(
        "SYPHON_TOKEN",
        &["SYPHON_WINDOWD_TOKEN", "BT_WINDOWD_TOKEN"],
    );
    promote_alias(
        "SYPHON_COOKIE",
        &["SYPHON_CLUSTER_COOKIE", "BT_CLUSTER_COOKIE"],
    );
    promote_alias("SYPHON_BROKER", &["BT_BROKER"]);
    promote_alias("SYPHON_QB_USER", &["BT_QB_USER"]);
    promote_alias("SYPHON_QB_PASS", &["BT_QB_PASS"]);

    // When explicit `--box` flags are passed on argv without `--broker`, do not implicitly pull in
    // ambient `SYPHON_BROKER` so `syphon-haul status $SYPHON_BOXES` runs pure brokerless direct mode.
    let argv_has_box = std::env::args_os().any(|a| {
        let s = a.to_string_lossy();
        s == "--box" || s.starts_with("--box=")
    });
    if argv_has_box {
        // SAFETY: called single-threaded at process start before Tokio runtime creation.
        unsafe {
            std::env::remove_var("SYPHON_BROKER");
        }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build tokio runtime")?;
    rt.block_on(async_main())
}

async fn async_main() -> Result<()> {
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let cli = Cli::parse();
    init_logging(cli.log_format);

    match cli.cmd {
        Command::Inspect {
            torrent,
            resume,
            state,
            qb_url,
            qb_user,
            qb_pass,
        } => {
            cmd_inspect(
                torrent,
                resume,
                state,
                qb_url,
                qb_user,
                qb_pass.unwrap_or_default(),
            )
            .await
        }

        Command::Status {
            boxes,
            broker,
            proxy,
            token,
            cookie,
            torrent,
            qb_url,
            qb_user,
            qb_pass,
        } => {
            cmd_status(
                boxes,
                broker,
                proxy,
                token,
                cookie,
                torrent,
                qb_url,
                qb_user,
                qb_pass.unwrap_or_default(),
            )
            .await
        }

        Command::Seed {
            torrent,
            boxes,
            broker,
            proxy,
            token,
            cookie,
            slots_per_box,
            slot_pct,
            shuffle,
            purge,
        } => {
            cmd_seed(
                torrent,
                boxes,
                broker,
                proxy,
                token,
                cookie,
                slots_per_box,
                slot_pct,
                shuffle,
                purge,
            )
            .await
        }

        Command::Run {
            torrent,
            resume,
            dest,
            state,
            boxes,
            broker,
            proxy,
            token,
            cookie,
            lease_target,
            workers_per_box,
            poll_ms,
            limit_pieces,
            limit_gib,
            create_missing,
            no_create_missing,
            qb_url,
            qb_user,
            qb_pass,
            pause_home_qb,
            no_pause_home_qb,
            finalize_qb,
            resume_qb,
        } => {
            let effective_pause_home_qb = pause_home_qb || !no_pause_home_qb;
            cmd_run(
                torrent,
                resume,
                dest,
                state,
                boxes,
                broker,
                proxy,
                token,
                cookie,
                lease_target,
                workers_per_box,
                poll_ms,
                limit_pieces,
                limit_gib,
                create_missing && !no_create_missing,
                qb_url,
                qb_user,
                qb_pass.unwrap_or_default(),
                effective_pause_home_qb,
                finalize_qb,
                resume_qb,
            )
            .await
        }

        Command::VerifyLocal {
            torrent,
            dest,
            start,
            count,
        } => cmd_verify_local(torrent, dest, start, count),
    }
}

async fn cmd_inspect(
    torrent: PathBuf,
    resume: Option<PathBuf>,
    state: Option<PathBuf>,
    qb_url: Option<String>,
    qb_user: String,
    qb_pass: String,
) -> Result<()> {
    let meta = TorrentMeta::from_file(&torrent)?;
    let n = meta.num_pieces() as usize;
    let mut have = vec![false; n];

    if let Some(resume_path) = &resume {
        let fr = load_fastresume_bitfield(resume_path, n)?;
        for (i, &h) in fr.iter().enumerate() {
            have[i] |= h;
        }
    }

    let mut journal_count = 0usize;
    if let Some(state_path) = &state
        && state_path.exists()
    {
        let j = StateJournal::load_or_create(state_path.clone(), &meta.infohash_hex)?;
        journal_count = j.verified_pieces().len();
        for &p in j.verified_pieces() {
            if let Some(slot) = have.get_mut(p as usize) {
                *slot = true;
            }
        }
    }

    let mut qb_extra = 0usize;
    if let Some(url) = qb_url {
        let qb = QbClient::new(url, qb_user, qb_pass)?;
        if let Err(e) = qb.login().await {
            warn!(error = %e, "qB login failed; continuing with fastresume/state only");
        } else if let Ok(states) = qb.piece_states(&meta.infohash_hex).await {
            for (i, &st) in states.iter().enumerate().take(n) {
                if st == 2 && !have[i] {
                    have[i] = true;
                    qb_extra += 1;
                }
            }
        }
    }

    let have_count = have.iter().filter(|&&b| b).count();
    let missing_count = n - have_count;
    let missing_bytes: u64 = (0..meta.num_pieces())
        .filter(|&p| !have[p as usize])
        .filter_map(|p| meta.piece_actual_length(p))
        .sum();

    println!("Torrent:      {}", meta.name);
    println!("Infohash:     {}", meta.infohash_hex);
    println!(
        "Total size:   {} B ({:.2} GiB), {} files",
        meta.total_size,
        meta.total_size as f64 / 1_073_741_824.0,
        meta.files.len()
    );
    println!(
        "Pieces:       {} (piece_len={} MiB, last={} B)",
        n,
        meta.piece_length / 1_048_576,
        meta.piece_actual_length(meta.num_pieces().saturating_sub(1))
            .unwrap_or(0)
    );
    println!(
        "Have:         {} / {} ({:.2}%) [journal={}, qb_live_extra={}]",
        have_count,
        n,
        have_count as f64 * 100.0 / n.max(1) as f64,
        journal_count,
        qb_extra
    );
    println!(
        "Missing:      {} pieces ({:.2} GiB)",
        missing_count,
        missing_bytes as f64 / 1_073_741_824.0
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn cmd_status(
    boxes: Vec<String>,
    broker: Option<String>,
    proxy: String,
    token: Option<String>,
    cookie: Option<String>,
    torrent: Option<PathBuf>,
    qb_url: Option<String>,
    qb_user: String,
    qb_pass: String,
) -> Result<()> {
    let meta = if let Some(tp) = &torrent {
        Some(TorrentMeta::from_file(tp)?)
    } else {
        None
    };

    let mut clients = Vec::new();
    let mut seen_names = HashSet::new();

    if let Some(ref broker_raw) = broker {
        let (cluster, broker_specs) = discover_broker_cluster_with_tuning(
            broker_raw,
            Some(&proxy),
            token.as_deref(),
            cookie.as_deref(),
            BoxClientTuning::default(),
        )
        .await?;
        println!(
            "Broker hub:   online={}/{} uptime={}s",
            cluster.online_nodes, cluster.total_nodes, cluster.hub_uptime_sec
        );
        for node in &cluster.nodes {
            if !node.online {
                println!(
                    "{:<12} OFFLINE (mode={:?}, state={:?}, fails={}, err={})",
                    node.name,
                    node.mode,
                    node.state,
                    node.consecutive_failures,
                    node.last_error.as_deref().unwrap_or("none")
                );
            }
        }
        for sp in broker_specs {
            if seen_names.insert(sp.name.clone()) {
                let c = BoxClient::new(&sp)?;
                clients.push((sp.name, c));
            }
        }
    }

    for raw in boxes {
        let spec = BoxEndpointSpec::parse_with_cookie(
            &raw,
            Some(&proxy),
            token.as_deref(),
            cookie.as_deref(),
        )?;
        if !seen_names.insert(spec.name.clone()) {
            bail!("duplicate box name {:?} across --broker / --box", spec.name);
        }
        let client = BoxClient::new(&spec)?;
        clients.push((spec.name, client));
    }

    let results = futures::future::join_all(
        clients
            .into_iter()
            .map(|(name, client)| async move { (name, client.status().await) }),
    )
    .await;

    let mut detected_hash = meta.as_ref().map(|m| m.infohash_hex.clone());
    let mut fleet_ul_total = 0u64;
    let mut fleet_dl_total = 0u64;
    let mut fleet_seeding_slots = 0usize;
    let mut fleet_ready_slots = 0usize;
    let mut piece_len = meta
        .as_ref()
        .map(|m| m.piece_length)
        .unwrap_or(16 * 1024 * 1024);

    for (name, res) in results {
        match res {
            Ok(st) => {
                if detected_hash.is_none() {
                    detected_hash = st.infohash.clone();
                }
                let life_ul = st.lifetime_uploaded_bytes.max(st.uploaded_bytes);
                let life_dl = st.lifetime_fetched_bytes.max(st.fetched_bytes);
                fleet_ul_total = fleet_ul_total.saturating_add(life_ul);
                fleet_dl_total = fleet_dl_total.saturating_add(life_dl);
                fleet_seeding_slots += st.slots_seeding;
                fleet_ready_slots += st.slots_ready;
                let err_suffix = st
                    .engine_error
                    .as_deref()
                    .map(|e| format!(" [ENGINE_ERROR: {e}]"))
                    .unwrap_or_default();
                println!(
                    "{:<12} loaded={:<5} slots={}/{}/{}/{} (free/dl/rdy/seed) q={} peers={} dl={:.2} MiB/s ul={:.2} MiB/s up={:.2} GiB (life {:.2}) rss={:.1} MiB free={:.2} GiB{}",
                    name,
                    st.loaded,
                    st.slots_free,
                    st.slots_downloading,
                    st.slots_ready,
                    st.slots_seeding,
                    st.lease_queued,
                    st.active_peers,
                    st.down_bps as f64 / 1_048_576.0,
                    st.up_bps as f64 / 1_048_576.0,
                    st.uploaded_bytes as f64 / 1_073_741_824.0,
                    life_ul as f64 / 1_073_741_824.0,
                    st.rss_bytes as f64 / 1_048_576.0,
                    st.disk_free_bytes as f64 / 1_073_741_824.0,
                    err_suffix,
                );
            }
            Err(e) => {
                println!("{:<12} ERROR: {e:#}", name);
            }
        }
    }

    if let Some(url) = qb_url {
        let Some(hash) = detected_hash else {
            warn!(
                "--qb-url provided but no infohash detected; pass --torrent to print combined ratio ledger"
            );
            return Ok(());
        };
        let qb = QbClient::new(url, qb_user, qb_pass)?;
        qb.login().await?;
        if let Some(info) = qb.torrent_info(&hash).await? {
            let home_ul = info.uploaded.max(0) as u64;
            let home_dl = info.downloaded.max(0) as u64;
            let torrent_size = meta
                .as_ref()
                .map(|m| m.total_size)
                .unwrap_or_else(|| info.total_size.max(0) as u64);
            if let Some(m) = &meta {
                piece_len = m.piece_length;
            }
            let combined_ul = home_ul.saturating_add(fleet_ul_total);
            let combined_dl = home_dl.saturating_add(fleet_dl_total);
            let net_ratio = if combined_dl > 0 {
                combined_ul as f64 / combined_dl as f64
            } else {
                0.0
            };
            let torrent_ratio = if torrent_size > 0 {
                combined_ul as f64 / torrent_size as f64
            } else {
                0.0
            };
            println!();
            println!("--- Unified Upload/Download Ledger ({hash}) ---");
            println!(
                "Home qB (relay-billed): up={:.2} GiB  down={:.2} GiB  ratio={:.2}  progress={:.2}%  state={}",
                home_ul as f64 / 1_073_741_824.0,
                home_dl as f64 / 1_073_741_824.0,
                info.ratio,
                info.progress * 100.0,
                info.state,
            );
            let resident_slots = fleet_seeding_slots + fleet_ready_slots;
            println!(
                "Fleet (free DC egress): up={:.2} GiB  down={:.2} GiB  resident_window={} slots ({} seeding + {} ready, {:.2} GiB)",
                fleet_ul_total as f64 / 1_073_741_824.0,
                fleet_dl_total as f64 / 1_073_741_824.0,
                resident_slots,
                fleet_seeding_slots,
                fleet_ready_slots,
                (resident_slots as u64 * piece_len) as f64 / 1_073_741_824.0,
            );
            println!(
                "Combined total:         up={:.2} GiB  down={:.2} GiB  swarm_ratio={:.2}x  vs_torrent_size={:.2}x",
                combined_ul as f64 / 1_073_741_824.0,
                combined_dl as f64 / 1_073_741_824.0,
                net_ratio,
                torrent_ratio,
            );
        } else {
            println!("Home qB: torrent {hash} not found");
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn cmd_seed(
    torrent: Option<PathBuf>,
    boxes: Vec<String>,
    broker: Option<String>,
    proxy: String,
    token: Option<String>,
    cookie: Option<String>,
    slots_per_box: Option<usize>,
    slot_pct: u8,
    shuffle: bool,
    purge: bool,
) -> Result<()> {
    let (_, clients) = resolve_fleet_clients(
        &boxes,
        broker.as_deref(),
        Some(&proxy),
        token.as_deref(),
        cookie.as_deref(),
    )
    .await?;

    if purge {
        let outcomes = futures::future::join_all(clients.into_iter().map(|client| async move {
            let res = client.purge_all().await;
            (client.name().to_string(), res)
        }))
        .await;

        let mut first_err = None;
        for (name, res) in outcomes {
            match res {
                Ok(resp) => {
                    println!(
                        "{:<12} purged={} (include_active=true) slots_free={} slots_seeding={}",
                        name, resp.purged, resp.slots_free, resp.slots_seeding
                    );
                }
                Err(e) => {
                    println!("{:<12} PURGE ERROR: {e:#}", name);
                    if first_err.is_none() {
                        first_err = Some(anyhow::Error::from(e));
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        return Ok(());
    }

    let torrent = torrent.context("--torrent is required unless --purge is set")?;
    let torrent_bytes = std::fs::read(&torrent)
        .with_context(|| format!("failed to read torrent {}", torrent.display()))?;
    let meta = TorrentMeta::from_bytes(&torrent_bytes)?;
    if meta.num_pieces() == 0 {
        bail!("torrent {} has 0 pieces", torrent.display());
    }
    let prepared = preflight_boxes(clients, &meta.infohash_hex, &torrent_bytes).await?;

    let mut all_pieces: Vec<u32> = (0..meta.num_pieces()).collect();
    if shuffle {
        use rand::seq::SliceRandom;
        let mut rng = rand::rng();
        all_pieces.shuffle(&mut rng);
    }

    let pct = usize::from(slot_pct.clamp(1, 100));
    let mut cursor = 0usize;
    let total_pieces = all_pieces.len();
    for p in prepared {
        let Some(st) = p.initial_status else {
            warn!(
                box_id = %p.client.name(),
                error = ?p.startup_error,
                "skipping unreachable box during seed window assignment"
            );
            continue;
        };
        let default_count = ((st.slots_total * pct) / 100).max(1);
        let count = slots_per_box
            .unwrap_or(default_count)
            .min(st.slots_total)
            .min(total_pieces);
        let mut slice = Vec::with_capacity(count);
        for _ in 0..count {
            slice.push(all_pieces[cursor % total_pieces]);
            cursor += 1;
        }

        // Cancel any orphaned Downloading/Ready/queued pieces outside `slice` so new seed leases
        // never get trapped in `lease_queued` behind stale slots.
        let cancel = if st.slots_downloading + st.slots_ready + st.lease_queued > 0 {
            let keep: HashSet<u32> = slice.iter().copied().collect();
            (0..meta.num_pieces())
                .filter(|pid| !keep.contains(pid))
                .collect()
        } else {
            Vec::new()
        };

        let resp = p.client.lease_seed_replace(slice, cancel).await?;
        println!(
            "{:<12} assigned_seed_pieces={} ({:.2} GiB) slots={}/{}/{}/{} (free/dl/rdy/seed)",
            p.client.name(),
            count,
            (count as u64 * meta.piece_length) as f64 / 1_073_741_824.0,
            resp.slots_free,
            resp.slots_downloading,
            resp.slots_ready,
            resp.slots_seeding,
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn cmd_run(
    torrent: PathBuf,
    resume: Option<PathBuf>,
    dest: PathBuf,
    state: PathBuf,
    boxes: Vec<String>,
    broker: Option<String>,
    proxy: String,
    token: Option<String>,
    cookie: Option<String>,
    lease_target: usize,
    workers_per_box: usize,
    poll_ms: u64,
    limit_pieces: Option<usize>,
    limit_gib: Option<f64>,
    create_missing: bool,
    qb_url: Option<String>,
    qb_user: String,
    qb_pass: String,
    pause_home_qb: bool,
    finalize_qb: bool,
    resume_qb: bool,
) -> Result<()> {
    if (finalize_qb || resume_qb) && qb_url.is_none() {
        bail!("--finalize-qb and --resume-qb require --qb-url");
    }

    let torrent_bytes = std::fs::read(&torrent)
        .with_context(|| format!("failed to read torrent {}", torrent.display()))?;
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes)?);
    let n = meta.num_pieces() as usize;

    let mut have = if let Some(resume_path) = &resume {
        load_fastresume_bitfield(resume_path, n)?
    } else {
        vec![false; n]
    };

    let journal = StateJournal::load_or_create(state, &meta.infohash_hex)?;
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest.clone(), create_missing));

    let (_, clients) = resolve_fleet_clients(
        &boxes,
        broker.as_deref(),
        Some(&proxy),
        token.as_deref(),
        cookie.as_deref(),
    )
    .await?;

    // Read-only qB login, .!qB split-file safety check, & piece-state merge first;
    // never pause home qB until boxes pass preflight.
    let qb = if let Some(url) = qb_url {
        let client = QbClient::new(url, qb_user, qb_pass)?;
        client.login().await?;
        client
            .ensure_no_incomplete_qb_paths(&meta.infohash_hex, &meta, &dest)
            .await?;
        match client.piece_states(&meta.infohash_hex).await {
            Ok(states) => {
                let mut live_added = 0usize;
                for (i, &st) in states.iter().enumerate().take(n) {
                    if st == 2 && !have[i] {
                        have[i] = true;
                        live_added += 1;
                    }
                }
                info!(live_added, "merged live home qB piece states");
            }
            Err(e) => warn!(error = %e, "could not read live qB pieceStates"),
        }
        Some(client)
    } else {
        None
    };

    let already_complete =
        (0..meta.num_pieces()).all(|p| have[p as usize] || journal.verified_pieces().contains(&p));

    let summary = if already_complete {
        writer.materialize_empty_files()?;
        info!(
            "all {} pieces already verified; skipping box preflight and haul",
            meta.num_pieces()
        );
        HaulSummary {
            initial_missing: 0,
            pieces_verified_this_run: 0,
            bytes_verified_this_run: 0,
            remaining_missing: 0,
            failed_pieces: 0,
            elapsed: Duration::ZERO,
        }
    } else {
        let prepared = preflight_boxes(clients, &meta.infohash_hex, &torrent_bytes).await?;

        if let Some(ref client) = qb {
            if pause_home_qb {
                info!("boxes preflighted; pausing home qB torrent during haul");
                client.stop_torrent(&meta.infohash_hex).await?;
                match client.piece_states(&meta.infohash_hex).await {
                    Ok(states) => {
                        let mut post_pause_added = 0usize;
                        for (i, &st) in states.iter().enumerate().take(n) {
                            if st == 2 && !have[i] {
                                have[i] = true;
                                post_pause_added += 1;
                            }
                        }
                        if post_pause_added > 0 {
                            info!(
                                post_pause_added,
                                "merged home qB pieces completed during preflight"
                            );
                        }
                    }
                    Err(e) => warn!(error = %e, "could not re-read qB pieceStates after pause"),
                }
            } else {
                warn!(
                    "--no-pause-home-qb active: home qB remains running and may self-peer over metered relay or write concurrently"
                );
            }
        }

        let limit_bytes = limit_gib.map(|g| (g * 1_073_741_824.0) as u64);
        let cfg = HaulConfig {
            lease_target,
            workers_per_box: workers_per_box.max(1),
            poll_interval: Duration::from_millis(poll_ms.max(100)),
            retry_cooldown: Duration::from_secs(5),
            limit_pieces,
            limit_bytes,
        };

        let cancel = CancellationToken::new();
        let sig_cancel = cancel.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            info!("Ctrl-C received; shutting down cleanly");
            sig_cancel.cancel();
        });

        run_haul_prepared(
            meta.clone(),
            &torrent_bytes,
            &have,
            journal,
            writer,
            prepared,
            cfg,
            cancel,
        )
        .await?
    };

    if summary.remaining_missing == 0 && (finalize_qb || resume_qb) {
        let Some(qb_client) = qb else {
            bail!("--finalize-qb and --resume-qb require --qb-url");
        };
        let final_info = qb_client.finalize_recheck(&meta.infohash_hex).await?;
        info!(
            state = %final_info.state,
            progress = final_info.progress,
            amount_left = final_info.amount_left,
            "home qB final recheck verified 100% complete"
        );
        if resume_qb {
            qb_client.start_torrent(&meta.infohash_hex).await?;
            info!(
                infohash = %meta.infohash_hex,
                "resumed completed torrent in home qB for seeding"
            );
        }
    }

    Ok(())
}

fn cmd_verify_local(torrent: PathBuf, dest: PathBuf, start: u32, count: Option<u32>) -> Result<()> {
    let meta = Arc::new(TorrentMeta::from_file(&torrent)?);
    let total = meta.num_pieces();
    let end = count
        .map(|c| start.saturating_add(c).min(total))
        .unwrap_or(total);
    let writer = DiskWriter::new(meta, dest, false);
    let mut ok = 0u32;
    let mut missing = 0u32;
    for p in start..end {
        if writer.verify_existing_piece(p)? {
            ok += 1;
        } else {
            missing += 1;
        }
    }
    println!("Verified range [{start}, {end}): ok={ok} missing/mismatch={missing}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_schema_validates_and_does_not_leak_default_qb_password() {
        Cli::command().debug_assert();
        let mut cmd = Cli::command();

        for sub_name in ["inspect", "status", "run"] {
            let sub = cmd
                .find_subcommand_mut(sub_name)
                .unwrap_or_else(|| panic!("missing subcommand {sub_name}"));
            let qb_pass_arg = sub
                .get_arguments()
                .find(|a| a.get_id() == "qb_pass")
                .unwrap_or_else(|| panic!("missing qb_pass arg on {sub_name}"));
            assert!(
                qb_pass_arg.get_default_values().is_empty(),
                "subcommand {sub_name} must not define a hardcoded default password for --qb-pass"
            );
            let help = sub.render_long_help().to_string();
            assert!(
                !help.contains("--qb-pass <QB_PASS> [default:"),
                "subcommand {sub_name} leaked default password in --help:\n{help}"
            );
        }

        for sub_name in ["status", "seed", "run"] {
            let sub = cmd
                .find_subcommand(sub_name)
                .unwrap_or_else(|| panic!("missing subcommand {sub_name}"));
            let proxy_arg = sub
                .get_arguments()
                .find(|a| a.get_id() == "proxy")
                .unwrap_or_else(|| panic!("missing proxy arg on {sub_name}"));
            assert_eq!(
                proxy_arg.get_default_values(),
                &[std::ffi::OsStr::new("none")],
                "subcommand {sub_name} --proxy must default to 'none'"
            );
        }
    }

    #[test]
    fn run_defaults_to_pausing_home_qb_unless_no_pause_flag_set() {
        let cli_default = Cli::try_parse_from([
            "syphon-haul",
            "run",
            "--torrent",
            "a.torrent",
            "--dest",
            "/tmp/out",
            "--box",
            "b1=http://127.0.0.1:65225@none",
            "--qb-url",
            "http://127.0.0.1:8080",
        ])
        .unwrap();
        match cli_default.cmd {
            Command::Run {
                pause_home_qb,
                no_pause_home_qb,
                ..
            } => {
                assert!(pause_home_qb || !no_pause_home_qb);
            }
            _ => panic!("expected Run"),
        }

        let cli_opt_out = Cli::try_parse_from([
            "syphon-haul",
            "run",
            "--torrent",
            "a.torrent",
            "--dest",
            "/tmp/out",
            "--box",
            "b1=http://127.0.0.1:65225@none",
            "--qb-url",
            "http://127.0.0.1:8080",
            "--no-pause-home-qb",
        ])
        .unwrap();
        match cli_opt_out.cmd {
            Command::Run {
                pause_home_qb,
                no_pause_home_qb,
                ..
            } => {
                assert!(!pause_home_qb && no_pause_home_qb);
            }
            _ => panic!("expected Run"),
        }
    }

    #[test]
    fn cli_accepts_broker_without_boxes_and_seed_purge_without_torrent() {
        let st = Cli::try_parse_from([
            "syphon-haul",
            "status",
            "--broker",
            "https://198.51.100.10:65226",
        ])
        .unwrap();
        assert!(matches!(
            st.cmd,
            Command::Status {
                broker: Some(_),
                ..
            }
        ));

        let purge = Cli::try_parse_from([
            "syphon-haul",
            "seed",
            "--purge",
            "--broker",
            "https://198.51.100.10:65226",
        ])
        .unwrap();
        assert!(matches!(
            purge.cmd,
            Command::Seed {
                torrent: None,
                purge: true,
                broker: Some(_),
                ..
            }
        ));

        let run = Cli::try_parse_from([
            "syphon-haul",
            "run",
            "--torrent",
            "a.torrent",
            "--dest",
            "/tmp/out",
            "--broker",
            "https://198.51.100.10:65226",
        ])
        .unwrap();
        assert!(matches!(
            run.cmd,
            Command::Run {
                broker: Some(_),
                ..
            }
        ));

        // Reject missing both --box and --broker when SYPHON_BROKER is unset.
        if std::env::var_os("SYPHON_BROKER").is_none() {
            assert!(Cli::try_parse_from(["syphon-haul", "status"]).is_err());
        }
    }
}
