use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use rand::seq::SliceRandom;
use syphon_common::api::StatusResponse;
use syphon_common::torrent::TorrentMeta;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::box_client::BoxClient;
use crate::error::HaulError;
use crate::state::{HaulStateFile, StateJournal};
use crate::writer::DiskWriter;

const ENDGAME_THRESHOLD_PIECES: usize = 64;
const MAX_PIECE_FAILURES: u32 = 3;
const QUARANTINE_ERROR_THRESHOLD: u32 = 3;
const MAX_QUARANTINE_COOLDOWN: Duration = Duration::from_secs(60);
const CTRL_C_DRAIN_GRACE: Duration = Duration::from_secs(5);
const SHUTDOWN_RPC_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone)]
pub struct HaulConfig {
    pub lease_target: usize,
    pub workers_per_box: usize,
    pub poll_interval: Duration,
    pub retry_cooldown: Duration,
    pub limit_pieces: Option<usize>,
    pub limit_bytes: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct HaulSummary {
    pub initial_missing: usize,
    pub pieces_verified_this_run: usize,
    pub bytes_verified_this_run: u64,
    pub remaining_missing: usize,
    pub failed_pieces: usize,
    pub elapsed: Duration,
}

struct PullJob {
    box_idx: usize,
    client: BoxClient,
    piece: u32,
    expected_len: u64,
}

struct PullEvent {
    box_idx: usize,
    piece: u32,
    result: Result<u64, HaulError>,
}

struct FlushOutcome {
    generation: u64,
    staged_acks: Vec<(usize, u32)>,
    result: Result<(), HaulError>,
}

struct BoxTracker {
    client: BoxClient,
    notify: Arc<Notify>,
    online: bool,
    leased: HashSet<u32>,
    pulling: HashSet<u32>,
    ready_set: HashSet<u32>,
    pending_ack: Vec<u32>,
    pending_purge: Vec<u32>,
    pending_cancel: Vec<u32>,
    slots_total: usize,
    slots_free: usize,
    slots_seeding: usize,
    active_peers: usize,
    down_bps: u64,
    rss_bytes: u64,
    disk_free_bytes: u64,
    uptime_sec: u64,
    consecutive_errors: u32,
    cooldown_until: Option<Instant>,
    last_progress_at: Instant,
}

impl BoxTracker {
    fn is_stalled(&self, now: Instant, cfg: &HaulConfig) -> bool {
        if !self.online || self.consecutive_errors > 0 {
            return true;
        }
        if self.cooldown_until.is_some_and(|until| now < until) {
            return true;
        }
        let stall_window = (cfg.poll_interval * 4).max(cfg.retry_cooldown * 2);
        if self.down_bps == 0
            && self.active_peers == 0
            && self.ready_set.is_empty()
            && self.pulling.is_empty()
            && now.duration_since(self.last_progress_at) >= stall_window
        {
            return true;
        }
        let deep_stall =
            (cfg.retry_cooldown * 6).clamp(Duration::from_millis(300), Duration::from_secs(30));
        self.ready_set.is_empty()
            && self.pulling.is_empty()
            && now.duration_since(self.last_progress_at) >= deep_stall
    }
}

struct SchedulerState {
    accepting_pulls: bool,
    unassigned: VecDeque<u32>,
    verified: HashSet<u32>,
    /// Pieces verified in RAM and written to page cache, awaiting `fdatasync` + `StateJournal` commit
    /// before their remote `ack` is released to `pending_ack`.
    unflushed_verified: HashSet<u32>,
    staged_acks: Vec<(usize, u32)>,
    flush_in_flight: bool,
    /// Piece -> set of box indices currently holding a lease (size 1 normally, >1 in tail endgame).
    lease_owners: HashMap<u32, HashSet<usize>>,
    /// Piece -> box index currently pulling it over HTTP.
    pulling_global: HashMap<u32, usize>,
    /// Global piece failure counter (local disk errors or cross-fleet failures).
    piece_failures: HashMap<u32, u32>,
    /// Per-(box_idx, piece) failure counter so 1 bad box transfers the piece to healthy peers first.
    box_piece_failures: HashMap<(usize, u32), u32>,
    /// Per-(box_idx, piece) cooldown preventing a failing box from immediately re-popping a reassigned piece.
    box_piece_not_before: HashMap<(usize, u32), Instant>,
    /// Global piece cooldown (used for single-box / local-disk retry pacing).
    retry_not_before: HashMap<u32, Instant>,
    /// Pieces that exceeded failure limits across available boxes and had their leases released.
    abandoned_pieces: HashSet<u32>,
    boxes: Vec<BoxTracker>,
    journal: StateJournal,
    verified_this_run: usize,
    bytes_this_run: u64,
}

impl SchedulerState {
    fn active_remaining(&self) -> usize {
        self.unassigned.len() + self.lease_owners.len()
    }

    fn total_remaining(&self) -> usize {
        self.unassigned.len() + self.lease_owners.len() + self.abandoned_pieces.len()
    }

    fn limit_reached(&self, cfg: &HaulConfig) -> bool {
        if let Some(max_p) = cfg.limit_pieces
            && self.verified_this_run >= max_p
        {
            return true;
        }
        if let Some(max_b) = cfg.limit_bytes
            && self.bytes_this_run >= max_b
        {
            return true;
        }
        false
    }

    fn healthy_box_count(&self, now: Instant) -> usize {
        self.boxes
            .iter()
            .filter(|b| {
                b.online
                    && b.consecutive_errors < QUARANTINE_ERROR_THRESHOLD
                    && b.cooldown_until.is_none_or(|u| now >= u)
            })
            .count()
    }

    fn notify_idle_boxes(&self, except: Option<usize>) {
        for (idx, b) in self.boxes.iter().enumerate() {
            if Some(idx) != except && b.cooldown_until.is_none() {
                b.notify.notify_one();
            }
        }
    }

    fn quarantine_and_revoke_leases(
        &mut self,
        box_idx: usize,
        cfg: &HaulConfig,
        reason: &str,
    ) -> usize {
        let errs = self.boxes[box_idx]
            .consecutive_errors
            .max(QUARANTINE_ERROR_THRESHOLD);
        let shift = (errs - QUARANTINE_ERROR_THRESHOLD).min(4);
        let base = cfg.retry_cooldown.max(Duration::from_millis(20));
        let cooldown = (base * (1u32 << shift)).min(MAX_QUARANTINE_COOLDOWN);
        let until = Instant::now() + cooldown;
        self.boxes[box_idx].online = false;
        self.boxes[box_idx].cooldown_until = Some(until);
        self.boxes[box_idx].ready_set.clear();

        let revocable: Vec<u32> = self.boxes[box_idx]
            .leased
            .iter()
            .copied()
            .filter(|pid| !self.boxes[box_idx].pulling.contains(pid))
            .collect();

        let mut returned_to_unassigned = 0usize;
        for pid in &revocable {
            self.boxes[box_idx].leased.remove(pid);
            if !self.boxes[box_idx].pending_cancel.contains(pid) {
                self.boxes[box_idx].pending_cancel.push(*pid);
            }
            let empty_owners = if let Some(owners) = self.lease_owners.get_mut(pid) {
                owners.remove(&box_idx);
                owners.is_empty()
            } else {
                false
            };
            if empty_owners {
                self.lease_owners.remove(pid);
                if !self.verified.contains(pid) && !self.abandoned_pieces.contains(pid) {
                    self.unassigned.push_front(*pid);
                    returned_to_unassigned += 1;
                }
            }
        }

        warn!(
            box_id = %self.boxes[box_idx].client.name(),
            consecutive_errors = self.boxes[box_idx].consecutive_errors,
            cooldown_ms = cooldown.as_millis() as u64,
            revoked_leases = revocable.len(),
            requeued = returned_to_unassigned,
            reason,
            "quarantining degraded box and revoking unpulled leases"
        );

        if returned_to_unassigned > 0 {
            self.notify_idle_boxes(Some(box_idx));
        }
        returned_to_unassigned
    }
}

pub struct PreparedBox {
    pub client: BoxClient,
    pub initial_status: Option<StatusResponse>,
    pub startup_error: Option<String>,
}

enum PreflightOutcome {
    Healthy(Box<StatusResponse>),
    Unreachable(String),
    Fatal(anyhow::Error),
}

async fn preflight_one_box(
    client: &BoxClient,
    expected_infohash: &str,
    torrent_bytes: &[u8],
) -> PreflightOutcome {
    let health = match client.health_startup().await {
        Ok(h) => h,
        Err(HaulError::HttpStatus {
            status: 401 | 403, ..
        }) => {
            return PreflightOutcome::Fatal(anyhow::anyhow!(
                "box {} rejected authentication token on /health",
                client.name()
            ));
        }
        Err(e) => return PreflightOutcome::Unreachable(format!("{e:#}")),
    };

    if health.loaded
        && health.infohash.is_some()
        && health.infohash.as_deref() != Some(expected_infohash)
    {
        return PreflightOutcome::Fatal(anyhow::anyhow!(
            "box {} already loaded different torrent {:?} (expected {})",
            client.name(),
            health.infohash,
            expected_infohash
        ));
    }

    if !health.loaded || health.engine_error.is_some() || !health.ok {
        if health.engine_error.is_some() || !health.ok {
            warn!(
                box_id = %client.name(),
                engine_error = ?health.engine_error,
                "box engine is in error state during preflight; reloading .torrent to recover"
            );
        } else {
            info!(box_id = %client.name(), "box has no torrent loaded; uploading .torrent");
        }
        match client.upload_torrent(torrent_bytes.to_vec()).await {
            Ok(uploaded) => {
                if uploaded.infohash.as_deref() != Some(expected_infohash) {
                    return PreflightOutcome::Fatal(anyhow::anyhow!(
                        "box {} loaded mismatched infohash {:?} (expected {})",
                        client.name(),
                        uploaded.infohash,
                        expected_infohash
                    ));
                }
                if let Some(err) = uploaded.engine_error {
                    return PreflightOutcome::Unreachable(format!(
                        "engine remained in error after POST /torrent: {err}"
                    ));
                }
            }
            Err(HaulError::HttpStatus {
                status: 401 | 403, ..
            }) => {
                return PreflightOutcome::Fatal(anyhow::anyhow!(
                    "box {} rejected authentication token on POST /torrent",
                    client.name()
                ));
            }
            Err(e) => return PreflightOutcome::Unreachable(format!("{e:#}")),
        }
    }

    match client.status().await {
        Ok(st) => {
            if let Some(err) = &st.engine_error {
                return PreflightOutcome::Unreachable(format!(
                    "box {} reported engine_error: {err}",
                    client.name()
                ));
            }
            info!(
                box_id = %client.name(),
                slots_total = st.slots_total,
                slots_free = st.slots_free,
                ready = st.ready_pieces.len(),
                rss_mib = format!("{:.1}", st.rss_bytes as f64 / 1_048_576.0),
                disk_free_gib = format!("{:.2}", st.disk_free_bytes as f64 / 1_073_741_824.0),
                "box connected"
            );
            PreflightOutcome::Healthy(Box::new(st))
        }
        Err(HaulError::HttpStatus {
            status: 401 | 403, ..
        }) => PreflightOutcome::Fatal(anyhow::anyhow!(
            "box {} rejected authentication token on GET /status",
            client.name()
        )),
        Err(e) => PreflightOutcome::Unreachable(format!("{e:#}")),
    }
}

/// Probe all configured boxes concurrently, uploading `.torrent` where needed.
/// Succeeds as long as `>= 1` box is healthy (placing unreachable boxes into backoff cooldown so
/// they can rejoin mid-haul if they recover); fails immediately on auth/infohash misconfiguration
/// or if `0` boxes are reachable.
pub async fn preflight_boxes(
    clients: Vec<BoxClient>,
    expected_infohash: &str,
    torrent_bytes: &[u8],
) -> Result<Vec<PreparedBox>> {
    if clients.is_empty() {
        bail!("at least one --box must be configured");
    }

    let outcomes = futures::future::join_all(
        clients
            .iter()
            .map(|c| preflight_one_box(c, expected_infohash, torrent_bytes)),
    )
    .await;

    let mut prepared = Vec::with_capacity(clients.len());
    let mut healthy_count = 0usize;
    let mut offline_errors = Vec::new();

    for (client, outcome) in clients.into_iter().zip(outcomes) {
        match outcome {
            PreflightOutcome::Healthy(st) => {
                healthy_count += 1;
                prepared.push(PreparedBox {
                    client,
                    initial_status: Some(*st),
                    startup_error: None,
                });
            }
            PreflightOutcome::Unreachable(err) => {
                warn!(
                    box_id = %client.name(),
                    error = %err,
                    "box unreachable during preflight; placing in cooldown to retry mid-haul"
                );
                offline_errors.push(format!("{}: {err}", client.name()));
                prepared.push(PreparedBox {
                    client,
                    initial_status: None,
                    startup_error: Some(err),
                });
            }
            PreflightOutcome::Fatal(err) => return Err(err),
        }
    }

    if healthy_count == 0 {
        bail!(
            "all {} configured boxes unreachable on startup: {}",
            prepared.len(),
            offline_errors.join("; ")
        );
    }

    Ok(prepared)
}

#[allow(clippy::too_many_arguments)]
pub async fn run_haul(
    meta: Arc<TorrentMeta>,
    torrent_bytes: Vec<u8>,
    initial_have: &[bool],
    journal: StateJournal,
    writer: Arc<DiskWriter>,
    clients: Vec<BoxClient>,
    cfg: HaulConfig,
    cancel: CancellationToken,
) -> Result<HaulSummary> {
    if clients.is_empty() {
        bail!("at least one --box must be configured");
    }

    let already_complete = (0..meta.num_pieces()).all(|p| {
        initial_have.get(p as usize).copied().unwrap_or(false)
            || journal.verified_pieces().contains(&p)
    });
    if already_complete {
        writer.materialize_empty_files()?;
        info!(
            "all {} pieces already verified; nothing to haul",
            meta.num_pieces()
        );
        return Ok(HaulSummary {
            initial_missing: 0,
            pieces_verified_this_run: 0,
            bytes_verified_this_run: 0,
            remaining_missing: 0,
            failed_pieces: 0,
            elapsed: Duration::ZERO,
        });
    }

    let prepared = preflight_boxes(clients, &meta.infohash_hex, &torrent_bytes).await?;
    run_haul_prepared(
        meta,
        &torrent_bytes,
        initial_have,
        journal,
        writer,
        prepared,
        cfg,
        cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_haul_prepared(
    meta: Arc<TorrentMeta>,
    torrent_bytes: &[u8],
    initial_have: &[bool],
    journal: StateJournal,
    writer: Arc<DiskWriter>,
    prepared: Vec<PreparedBox>,
    cfg: HaulConfig,
    cancel: CancellationToken,
) -> Result<HaulSummary> {
    if prepared.is_empty() {
        bail!("at least one --box must be configured");
    }

    let mut verified = HashSet::new();
    for (idx, &has) in initial_have.iter().enumerate() {
        if has {
            verified.insert(u32::try_from(idx)?);
        }
    }
    for &p in journal.verified_pieces() {
        verified.insert(p);
    }

    let mut missing: Vec<u32> = (0..meta.num_pieces())
        .filter(|p| !verified.contains(p))
        .collect();
    let initial_missing = missing.len();

    if initial_missing == 0 {
        writer.materialize_empty_files()?;
        info!(
            "all {} pieces already verified; nothing to haul",
            meta.num_pieces()
        );
        return Ok(HaulSummary {
            initial_missing: 0,
            pieces_verified_this_run: 0,
            bytes_verified_this_run: 0,
            remaining_missing: 0,
            failed_pieces: 0,
            elapsed: Duration::ZERO,
        });
    }

    // Shuffle missing pieces so boxes spread across the torrent rather than clustering.
    let mut rng = rand::rng();
    missing.shuffle(&mut rng);

    let now = Instant::now();
    let initial_cooldown = cfg.retry_cooldown.max(Duration::from_millis(20));
    let boxes: Vec<BoxTracker> = prepared
        .into_iter()
        .map(|p| match p.initial_status {
            Some(st) => BoxTracker {
                client: p.client,
                notify: Arc::new(Notify::new()),
                online: true,
                leased: HashSet::new(),
                pulling: HashSet::new(),
                ready_set: st.ready_pieces.into_iter().collect(),
                pending_ack: Vec::new(),
                pending_purge: Vec::new(),
                pending_cancel: Vec::new(),
                slots_total: st.slots_total,
                slots_free: st.slots_free,
                slots_seeding: st.slots_seeding,
                active_peers: st.active_peers,
                down_bps: st.down_bps,
                rss_bytes: st.rss_bytes,
                disk_free_bytes: st.disk_free_bytes,
                uptime_sec: st.uptime_sec,
                consecutive_errors: 0,
                cooldown_until: None,
                last_progress_at: now,
            },
            None => BoxTracker {
                client: p.client,
                notify: Arc::new(Notify::new()),
                online: false,
                leased: HashSet::new(),
                pulling: HashSet::new(),
                ready_set: HashSet::new(),
                pending_ack: Vec::new(),
                pending_purge: Vec::new(),
                pending_cancel: Vec::new(),
                slots_total: 0,
                slots_free: 0,
                slots_seeding: 0,
                active_peers: 0,
                down_bps: 0,
                rss_bytes: 0,
                disk_free_bytes: 0,
                uptime_sec: 0,
                consecutive_errors: QUARANTINE_ERROR_THRESHOLD,
                cooldown_until: Some(now + initial_cooldown),
                last_progress_at: now,
            },
        })
        .collect();

    let num_boxes = boxes.len();
    let sched = Arc::new(Mutex::new(SchedulerState {
        accepting_pulls: true,
        unassigned: VecDeque::from(missing),
        verified,
        unflushed_verified: HashSet::new(),
        staged_acks: Vec::new(),
        flush_in_flight: false,
        lease_owners: HashMap::new(),
        pulling_global: HashMap::new(),
        piece_failures: HashMap::new(),
        box_piece_failures: HashMap::new(),
        box_piece_not_before: HashMap::new(),
        retry_not_before: HashMap::new(),
        abandoned_pieces: HashSet::new(),
        boxes,
        journal,
        verified_this_run: 0,
        bytes_this_run: 0,
    }));

    let (job_tx, mut job_rx) = mpsc::unbounded_channel::<PullJob>();
    let actor_cancel = CancellationToken::new();
    let mut box_actors = JoinSet::new();
    let torrent_arc: Arc<[u8]> = Arc::from(torrent_bytes);

    for box_idx in 0..num_boxes {
        let sched_clone = sched.clone();
        let meta_clone = meta.clone();
        let torrent_clone = torrent_arc.clone();
        let cfg_clone = cfg.clone();
        let job_tx_clone = job_tx.clone();
        let box_cancel = actor_cancel.clone();
        box_actors.spawn(async move {
            run_box_actor(
                box_idx,
                sched_clone,
                meta_clone,
                torrent_clone,
                cfg_clone,
                job_tx_clone,
                box_cancel,
            )
            .await;
        });
    }
    drop(job_tx);

    let mut pull_set = JoinSet::<PullEvent>::new();
    let mut flush_set = JoinSet::<FlushOutcome>::new();

    let started_at = Instant::now();
    let mut prev_log_at = started_at;
    let mut prev_log_bytes = 0u64;
    let mut log_ticker = tokio::time::interval(Duration::from_secs(10));
    log_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume immediate initial tick so first progress log prints after 10s.
    log_ticker.tick().await;

    let mut fatal_err: Option<anyhow::Error> = None;

    loop {
        while let Ok(job) = job_rx.try_recv() {
            spawn_pull_job(&mut pull_set, job, &sched, &writer, &cfg, &cancel).await;
        }

        maybe_spawn_journal_flush(&sched, &writer, &mut flush_set).await;

        {
            let mut s = sched.lock().await;
            if (s.active_remaining() == 0 && s.pulling_global.is_empty()) || s.limit_reached(&cfg) {
                s.accepting_pulls = false;
                break;
            }
        }

        if cancel.is_cancelled() {
            info!("cancellation requested; stopping new pulls and draining in-flight tasks");
            sched.lock().await.accepting_pulls = false;
            break;
        }

        tokio::select! {
            _ = cancel.cancelled() => {
                info!("cancellation signal received; stopping new pulls and draining in-flight tasks");
                sched.lock().await.accepting_pulls = false;
                break;
            }
            Some(job) = job_rx.recv() => {
                spawn_pull_job(&mut pull_set, job, &sched, &writer, &cfg, &cancel).await;
            }
            Some(join_res) = pull_set.join_next(), if !pull_set.is_empty() => {
                match join_res {
                    Ok(ev) => {
                        handle_pull_event(&sched, ev, &cfg, &cancel).await;
                        maybe_spawn_journal_flush(&sched, &writer, &mut flush_set).await;
                    }
                    Err(join_err) => {
                        warn!(error = %join_err, "pull task join error");
                    }
                }
            }
            Some(flush_res) = flush_set.join_next(), if !flush_set.is_empty() => {
                if let Err(e) = complete_journal_flush(&sched, flush_res).await {
                    fatal_err = Some(e);
                    sched.lock().await.accepting_pulls = false;
                    break;
                }
                maybe_spawn_journal_flush(&sched, &writer, &mut flush_set).await;
            }
            _ = log_ticker.tick() => {
                (prev_log_at, prev_log_bytes) =
                    log_progress(&sched, initial_missing, started_at, prev_log_at, prev_log_bytes)
                        .await;
            }
        }
    }

    // 1. Stop all per-box actors from issuing further status/lease/pull claims.
    actor_cancel.cancel();
    while box_actors.join_next().await.is_some() {}

    // Roll back any queued pull jobs that had not yet been spawned.
    while let Ok(job) = job_rx.try_recv() {
        rollback_unspawned_pull_job(&sched, &job).await;
    }

    // 2. Drain in-flight pull_and_write tasks (full drain on limit/completion, bounded grace on Ctrl-C).
    if cancel.is_cancelled() {
        let deadline = tokio::time::Instant::now() + CTRL_C_DRAIN_GRACE;
        while !pull_set.is_empty() {
            match tokio::time::timeout_at(deadline, pull_set.join_next()).await {
                Ok(Some(Ok(ev))) => {
                    handle_pull_event(&sched, ev, &cfg, &cancel).await;
                }
                Ok(Some(Err(join_err))) => {
                    warn!(error = %join_err, "in-flight pull task aborted during shutdown");
                }
                Ok(None) => break,
                Err(_) => {
                    warn!(
                        remaining_tasks = pull_set.len(),
                        "Ctrl-C drain grace timeout elapsed; aborting remaining network streams"
                    );
                    pull_set.abort_all();
                    while pull_set.join_next().await.is_some() {}
                    break;
                }
            }
        }
    } else {
        while let Some(join_res) = pull_set.join_next().await {
            if let Ok(ev) = join_res {
                handle_pull_event(&sched, ev, &cfg, &cancel).await;
            }
        }
    }

    // 3. Await any in-flight background journal flush, then run one final synchronous durable commit.
    while let Some(flush_res) = flush_set.join_next().await {
        if let Err(e) = complete_journal_flush(&sched, flush_res).await
            && fatal_err.is_none()
        {
            fatal_err = Some(e);
        }
    }
    if let Err(e) = flush_durable_blocking_once(&sched, &writer).await
        && fatal_err.is_none()
    {
        fatal_err = Some(e);
    }

    // Materialize 0-byte files if the torrent reached 0 remaining missing pieces.
    {
        let rem = sched.lock().await.total_remaining();
        if rem == 0
            && let Err(e) = writer.materialize_empty_files()
            && fatal_err.is_none()
        {
            fatal_err = Some(e.into());
        }
    }

    // 4. Concurrently flush pending acks, purges, AND cancel all remaining remote leases on every
    //    box so remote workers never waste bandwidth downloading orphaned Ready/Downloading pieces.
    flush_final_remote_state(&sched).await;

    if let Some(err) = fatal_err {
        return Err(err);
    }

    let s = sched.lock().await;
    let elapsed = started_at.elapsed();
    let rate_mib_s = if elapsed.as_secs_f64() > 0.0 {
        (s.bytes_this_run as f64 / 1_048_576.0) / elapsed.as_secs_f64()
    } else {
        0.0
    };
    info!(
        verified_this_run = s.verified_this_run,
        gib_verified = format!("{:.2}", s.bytes_this_run as f64 / 1_073_741_824.0),
        avg_mib_s = format!("{rate_mib_s:.2}"),
        remaining = s.total_remaining(),
        failed = s.abandoned_pieces.len(),
        elapsed_sec = elapsed.as_secs(),
        "haul session finished"
    );

    Ok(HaulSummary {
        initial_missing,
        pieces_verified_this_run: s.verified_this_run,
        bytes_verified_this_run: s.bytes_this_run,
        remaining_missing: s.total_remaining(),
        failed_pieces: s.abandoned_pieces.len(),
        elapsed,
    })
}

async fn run_box_actor(
    box_idx: usize,
    sched: Arc<Mutex<SchedulerState>>,
    meta: Arc<TorrentMeta>,
    torrent_bytes: Arc<[u8]>,
    cfg: HaulConfig,
    job_tx: mpsc::UnboundedSender<PullJob>,
    actor_cancel: CancellationToken,
) {
    let notify = { sched.lock().await.boxes[box_idx].notify.clone() };
    let mut ticker = tokio::time::interval(cfg.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        if actor_cancel.is_cancelled() {
            return;
        }

        // Honor exponential quarantine cooldown if this box is currently backed off.
        let maybe_wait = {
            let s = sched.lock().await;
            if !s.accepting_pulls {
                return;
            }
            s.boxes[box_idx]
                .cooldown_until
                .and_then(|until| until.checked_duration_since(Instant::now()))
        };
        if let Some(wait_dur) = maybe_wait {
            tokio::select! {
                _ = actor_cancel.cancelled() => return,
                _ = tokio::time::sleep(wait_dur) => {}
            }
            if actor_cancel.is_cancelled() {
                return;
            }
        }

        if let Err(e) = step_box(
            box_idx,
            &sched,
            &meta,
            &torrent_bytes,
            &cfg,
            &job_tx,
            &actor_cancel,
        )
        .await
        {
            if actor_cancel.is_cancelled() {
                return;
            }
            let mut s = sched.lock().await;
            s.boxes[box_idx].consecutive_errors =
                s.boxes[box_idx].consecutive_errors.saturating_add(1);
            let errs = s.boxes[box_idx].consecutive_errors;
            let err_str = format!("{e:#}");
            if errs >= QUARANTINE_ERROR_THRESHOLD {
                s.quarantine_and_revoke_leases(box_idx, &cfg, &err_str);
            } else {
                warn!(
                    box_id = %s.boxes[box_idx].client.name(),
                    consecutive_errors = errs,
                    error = %err_str,
                    "box step error"
                );
            }
        }

        tokio::select! {
            _ = actor_cancel.cancelled() => return,
            _ = notify.notified() => {}
            _ = ticker.tick() => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn step_box(
    box_idx: usize,
    sched: &Arc<Mutex<SchedulerState>>,
    meta: &Arc<TorrentMeta>,
    torrent_bytes: &[u8],
    cfg: &HaulConfig,
    job_tx: &mpsc::UnboundedSender<PullJob>,
    actor_cancel: &CancellationToken,
) -> Result<()> {
    let (client, acks_to_send, purges_to_send) = {
        let mut s = sched.lock().await;
        if !s.accepting_pulls {
            return Ok(());
        }
        (
            s.boxes[box_idx].client.clone(),
            std::mem::take(&mut s.boxes[box_idx].pending_ack),
            std::mem::take(&mut s.boxes[box_idx].pending_purge),
        )
    };

    // 1. Flush durable acks and purges first to free or rotate NVMe slots immediately.
    if !acks_to_send.is_empty() {
        match client.ack(acks_to_send.clone()).await {
            Ok(resp) => {
                debug!(
                    box_id = %client.name(),
                    acked = resp.acked,
                    deferred = resp.deferred,
                    slots_free = resp.slots_free,
                    slots_seeding = resp.slots_seeding,
                    "flushed acks"
                );
            }
            Err(e) => {
                let mut s = sched.lock().await;
                s.boxes[box_idx].pending_ack.extend(acks_to_send);
                s.boxes[box_idx].pending_purge.extend(purges_to_send);
                return Err(e.into());
            }
        }
    }
    if !purges_to_send.is_empty() {
        match client.ack_with_purge(purges_to_send.clone(), true).await {
            Ok(resp) => {
                debug!(
                    box_id = %client.name(),
                    purged = resp.acked,
                    slots_free = resp.slots_free,
                    "flushed purge acks"
                );
            }
            Err(e) => {
                let mut s = sched.lock().await;
                s.boxes[box_idx].pending_purge.extend(purges_to_send);
                return Err(e.into());
            }
        }
    }

    if actor_cancel.is_cancelled() {
        return Ok(());
    }

    // 2. Poll box status (auto-reload .torrent if the remote worker restarted empty or entered
    //    ManagedTorrentState::Error).
    let mut st = client.status().await?;
    if st.loaded
        && st.infohash.is_some()
        && st.infohash.as_deref() != Some(meta.infohash_hex.as_str())
    {
        bail!(
            "box {} is serving unexpected infohash {:?} (expected {})",
            client.name(),
            st.infohash,
            meta.infohash_hex
        );
    }

    let mut reloaded_torrent = false;
    if !st.loaded || st.engine_error.is_some() {
        if let Some(ref err) = st.engine_error {
            warn!(
                box_id = %client.name(),
                engine_error = %err,
                "box reported engine_error; reloading .torrent to recover"
            );
        } else {
            warn!(
                box_id = %client.name(),
                "box has no loaded torrent (restarted or newly recovered); uploading .torrent"
            );
        }
        let uploaded = client.upload_torrent(torrent_bytes.to_vec()).await?;
        if uploaded.infohash.as_deref() != Some(meta.infohash_hex.as_str()) {
            bail!(
                "box {} loaded mismatched infohash {:?}",
                client.name(),
                uploaded.infohash
            );
        }
        if let Some(err) = uploaded.engine_error {
            bail!(
                "box {} engine remained in error state after POST /torrent: {err}",
                client.name()
            );
        }
        reloaded_torrent = true;
        st = client.status().await?;
    }
    if let Some(err) = &st.engine_error {
        bail!(
            "box {} engine remained in error state after status check: {err}",
            client.name()
        );
    }

    // 3. Reconcile ready pieces, pick pull jobs, and compute lease top-ups under lock.
    let mut to_ack_redundant = Vec::new();
    let mut pulls_to_spawn = Vec::new();
    let mut newly_leased = Vec::new();
    let mut resync_leases = Vec::new();
    let lease_cancel;

    {
        let mut s = sched.lock().await;
        if !s.accepting_pulls || s.limit_reached(cfg) {
            return Ok(());
        }

        // First prune any stale entries in `leased` that were verified/abandoned elsewhere
        // BEFORE checking `box_restarted`, preventing false slot-reset alarms after endgame wins.
        let stale: Vec<u32> = s.boxes[box_idx]
            .leased
            .iter()
            .copied()
            .filter(|pid| {
                (s.verified.contains(pid) || s.abandoned_pieces.contains(pid))
                    && !s.boxes[box_idx].pulling.contains(pid)
            })
            .collect();
        for pid in stale {
            s.boxes[box_idx].leased.remove(&pid);
            if !s.boxes[box_idx].pending_cancel.contains(&pid) {
                s.boxes[box_idx].pending_cancel.push(pid);
            }
        }

        let was_online = s.boxes[box_idx].online;
        let prev_uptime = s.boxes[box_idx].uptime_sec;
        let box_restarted = was_online
            && !s.boxes[box_idx].leased.is_empty()
            && (reloaded_torrent
                || st.uptime_sec < prev_uptime
                || (st.slots_downloading + st.slots_ready + st.lease_queued == 0
                    && s.boxes[box_idx].pulling.is_empty()));

        let now = Instant::now();
        let prev_ready_count = s.boxes[box_idx].ready_set.len();
        let new_ready_set: HashSet<u32> = st.ready_pieces.iter().copied().collect();
        if !was_online || new_ready_set.len() > prev_ready_count {
            s.boxes[box_idx].last_progress_at = now;
        }
        if !was_online {
            info!(
                box_id = %s.boxes[box_idx].client.name(),
                slots_total = st.slots_total,
                slots_free = st.slots_free,
                "box recovered and joined active haul fleet"
            );
        }

        s.boxes[box_idx].online = true;
        s.boxes[box_idx].consecutive_errors = 0;
        s.boxes[box_idx].cooldown_until = None;
        s.boxes[box_idx].ready_set = new_ready_set;
        s.boxes[box_idx].slots_total = st.slots_total;
        s.boxes[box_idx].slots_free = st.slots_free;
        s.boxes[box_idx].slots_seeding = st.slots_seeding;
        s.boxes[box_idx].active_peers = st.active_peers;
        s.boxes[box_idx].down_bps = st.down_bps;
        s.boxes[box_idx].rss_bytes = st.rss_bytes;
        s.boxes[box_idx].disk_free_bytes = st.disk_free_bytes;
        s.boxes[box_idx].uptime_sec = st.uptime_sec;

        if box_restarted {
            resync_leases = s.boxes[box_idx]
                .leased
                .iter()
                .copied()
                .filter(|pid| {
                    !s.verified.contains(pid)
                        && !s.abandoned_pieces.contains(pid)
                        && !s.boxes[box_idx].pulling.contains(pid)
                })
                .collect();
            resync_leases.sort_unstable();
            if !resync_leases.is_empty() {
                warn!(
                    box_id = %s.boxes[box_idx].client.name(),
                    prev_uptime,
                    uptime_sec = st.uptime_sec,
                    resynced = resync_leases.len(),
                    "box slot table reset detected; re-syncing active leases"
                );
            }
        }

        lease_cancel = std::mem::take(&mut s.boxes[box_idx].pending_cancel);

        for &pid in &st.ready_pieces {
            if s.unflushed_verified.contains(&pid) {
                // Never ack or re-pull a piece whose local disk/journal sync is still in flight.
                continue;
            }
            if s.verified.contains(&pid) || s.abandoned_pieces.contains(&pid) {
                if !lease_cancel.contains(&pid) {
                    to_ack_redundant.push(pid);
                }
                continue;
            }
            if s.retry_not_before
                .get(&pid)
                .is_some_and(|&until| now < until)
            {
                continue;
            }
            if s.box_piece_not_before
                .get(&(box_idx, pid))
                .is_some_and(|&until| now < until)
            {
                continue;
            }
            if s.boxes[box_idx].pulling.len() + pulls_to_spawn.len() >= cfg.workers_per_box {
                break;
            }
            if s.pulling_global.contains_key(&pid) {
                continue;
            }
            // Claim ready piece (including leftover ready slots from a prior run).
            s.unassigned.retain(|&x| x != pid);
            s.boxes[box_idx].leased.insert(pid);
            s.lease_owners.entry(pid).or_default().insert(box_idx);
            s.boxes[box_idx].pulling.insert(pid);
            s.pulling_global.insert(pid, box_idx);
            pulls_to_spawn.push(pid);
        }

        // Compute desired active lease size for this box.
        let effective_target = cfg.lease_target.min(st.slots_total.max(1));
        let limit_cap = cfg
            .limit_pieces
            .map(|lim| lim.saturating_sub(s.verified_this_run + s.lease_owners.len()));

        let current_leased = s.boxes[box_idx].leased.len();
        let mut want_more = effective_target.saturating_sub(current_leased);
        if let Some(cap) = limit_cap {
            want_more = want_more.min(cap);
        }

        // Assign disjoint unassigned pieces, skipping pieces temporarily cooled down for this box.
        let mut skipped_for_cooldown = Vec::new();
        while want_more > 0 {
            let Some(pid) = s.unassigned.pop_front() else {
                break;
            };
            if s.verified.contains(&pid) || s.abandoned_pieces.contains(&pid) {
                continue;
            }
            if s.box_piece_not_before
                .get(&(box_idx, pid))
                .is_some_and(|&until| now < until)
            {
                skipped_for_cooldown.push(pid);
                continue;
            }
            s.boxes[box_idx].leased.insert(pid);
            s.lease_owners.entry(pid).or_default().insert(box_idx);
            newly_leased.push(pid);
            want_more -= 1;
        }
        for pid in skipped_for_cooldown.into_iter().rev() {
            s.unassigned.push_front(pid);
        }

        // Tail endgame & stalled-peer work-stealing:
        // Activate when unassigned is empty and EITHER total remaining leases <= ENDGAME_THRESHOLD_PIECES
        // OR any remaining leased piece sits exclusively on slow/stalled/degraded boxes.
        let avail_slots = s.boxes[box_idx].slots_free + s.boxes[box_idx].slots_seeding;
        if s.unassigned.is_empty() && want_more > 0 && avail_slots > 0 {
            let has_stalled_owner_piece = s.lease_owners.iter().any(|(pid, owners)| {
                !s.pulling_global.contains_key(pid)
                    && owners
                        .iter()
                        .all(|&oidx| oidx != box_idx && s.boxes[oidx].is_stalled(now, cfg))
            });
            let allow_endgame =
                s.lease_owners.len() <= ENDGAME_THRESHOLD_PIECES || has_stalled_owner_piece;

            if allow_endgame {
                let take_cap = want_more.min(avail_slots);
                // Rank candidates:
                // Priority 0: leased only to stalled/degraded boxes (rescue even if >64 remaining).
                // Priority 1 (only when <= ENDGAME_THRESHOLD_PIECES): still downloading on another box
                //             (not yet in any healthy box's ready_set).
                // Priority 2 (only when <= ENDGAME_THRESHOLD_PIECES): in another box's ready_set ONLY
                //             when that box's HTTP pull workers are completely saturated.
                let in_threshold = s.lease_owners.len() <= ENDGAME_THRESHOLD_PIECES;
                let mut ranked: Vec<(u8, u32)> = Vec::new();
                for (&pid, owners) in &s.lease_owners {
                    if s.verified.contains(&pid)
                        || s.abandoned_pieces.contains(&pid)
                        || s.boxes[box_idx].leased.contains(&pid)
                        || s.pulling_global.contains_key(&pid)
                        || s.box_piece_not_before
                            .get(&(box_idx, pid))
                            .is_some_and(|&until| now < until)
                    {
                        continue;
                    }

                    let all_owners_stalled = owners
                        .iter()
                        .all(|&oidx| s.boxes[oidx].is_stalled(now, cfg));
                    if all_owners_stalled {
                        ranked.push((0, pid));
                        continue;
                    }
                    if !in_threshold {
                        continue;
                    }

                    let ready_on_unsaturated_healthy = owners.iter().any(|&oidx| {
                        let ob = &s.boxes[oidx];
                        ob.online
                            && ob.consecutive_errors == 0
                            && ob.ready_set.contains(&pid)
                            && (ob.pulling.len() < cfg.workers_per_box
                                || ob.ready_set.len() <= cfg.workers_per_box)
                    });
                    if ready_on_unsaturated_healthy {
                        // Never waste swarm ingress stealing a piece already Ready on disk on a
                        // healthy box with free/unsaturated HTTP pull capacity.
                        continue;
                    }

                    let ready_anywhere = owners
                        .iter()
                        .any(|&oidx| s.boxes[oidx].ready_set.contains(&pid));
                    ranked.push((if ready_anywhere { 2 } else { 1 }, pid));
                }

                ranked.sort_unstable();
                for (_, pid) in ranked.into_iter().take(take_cap) {
                    s.boxes[box_idx].leased.insert(pid);
                    s.lease_owners.entry(pid).or_default().insert(box_idx);
                    newly_leased.push(pid);
                }
            }
        }
    }

    if !to_ack_redundant.is_empty() {
        let _ = client.ack(to_ack_redundant).await;
    }

    let mut lease_add = resync_leases;
    lease_add.extend_from_slice(&newly_leased);

    if (!lease_add.is_empty() || !lease_cancel.is_empty())
        && let Err(e) = client.lease(lease_add, lease_cancel.clone()).await
    {
        // Roll back unconfirmed `newly_leased`, `lease_cancel`, and any spawned pull claims
        // so failed `POST /lease` calls never strand pieces in local `leased` memory!
        let mut s = sched.lock().await;
        for pid in lease_cancel {
            if !s.boxes[box_idx].pending_cancel.contains(&pid) {
                s.boxes[box_idx].pending_cancel.push(pid);
            }
        }
        for pid in newly_leased {
            if !s.boxes[box_idx].pulling.contains(&pid) {
                s.boxes[box_idx].leased.remove(&pid);
                let empty = if let Some(owners) = s.lease_owners.get_mut(&pid) {
                    owners.remove(&box_idx);
                    owners.is_empty()
                } else {
                    false
                };
                if empty {
                    s.lease_owners.remove(&pid);
                    if !s.verified.contains(&pid) && !s.abandoned_pieces.contains(&pid) {
                        s.unassigned.push_front(pid);
                    }
                }
            }
        }
        for pid in pulls_to_spawn {
            s.boxes[box_idx].pulling.remove(&pid);
            if s.pulling_global.get(&pid) == Some(&box_idx) {
                s.pulling_global.remove(&pid);
            }
        }
        return Err(e.into());
    }

    // 4. Send claimed pull jobs to the central JoinSet supervisor.
    for pid in pulls_to_spawn {
        let Some(expected_len) = meta.piece_actual_length(pid) else {
            rollback_pull_claim(sched, box_idx, pid).await;
            continue;
        };
        let job = PullJob {
            box_idx,
            client: client.clone(),
            piece: pid,
            expected_len,
        };
        if let Err(send_err) = job_tx.send(job) {
            rollback_unspawned_pull_job(sched, &send_err.0).await;
        }
    }

    Ok(())
}

async fn rollback_pull_claim(sched: &Arc<Mutex<SchedulerState>>, box_idx: usize, pid: u32) {
    let mut s = sched.lock().await;
    s.boxes[box_idx].pulling.remove(&pid);
    if s.pulling_global.get(&pid) == Some(&box_idx) {
        s.pulling_global.remove(&pid);
    }
}

async fn rollback_unspawned_pull_job(sched: &Arc<Mutex<SchedulerState>>, job: &PullJob) {
    rollback_pull_claim(sched, job.box_idx, job.piece).await;
}

async fn spawn_pull_job(
    pull_set: &mut JoinSet<PullEvent>,
    job: PullJob,
    sched: &Arc<Mutex<SchedulerState>>,
    writer: &Arc<DiskWriter>,
    cfg: &HaulConfig,
    cancel: &CancellationToken,
) {
    {
        let s = sched.lock().await;
        if !s.accepting_pulls || s.limit_reached(cfg) || cancel.is_cancelled() {
            drop(s);
            rollback_unspawned_pull_job(sched, &job).await;
            return;
        }
    }

    let PullJob {
        box_idx,
        client,
        piece,
        expected_len,
    } = job;
    let pull_writer = writer.clone();
    let task_cancel = cancel.clone();

    pull_set.spawn(async move {
        let fetch_res = tokio::select! {
            _ = task_cancel.cancelled() => Err(HaulError::Transport {
                box_name: client.name().to_string(),
                op: format!("GET /piece/{piece}"),
                detail: "cancelled".to_string(),
            }),
            r = client.fetch_piece(piece, expected_len) => r,
        };

        let result = match fetch_res {
            Ok(data) => {
                let bytes = data.len() as u64;
                match tokio::task::spawn_blocking(move || {
                    pull_writer.verify_and_write_piece(piece, &data)
                })
                .await
                {
                    Ok(Ok(())) => Ok(bytes),
                    Ok(Err(e)) => Err(e),
                    Err(join_err) => Err(HaulError::local_msg(
                        Some(piece),
                        format!("blocking disk writer task panicked: {join_err}"),
                    )),
                }
            }
            Err(e) => Err(e),
        };

        PullEvent {
            box_idx,
            piece,
            result,
        }
    });
}

async fn handle_pull_event(
    sched: &Arc<Mutex<SchedulerState>>,
    ev: PullEvent,
    cfg: &HaulConfig,
    cancel: &CancellationToken,
) {
    let mut s = sched.lock().await;
    s.boxes[ev.box_idx].pulling.remove(&ev.piece);
    if s.pulling_global.get(&ev.piece) == Some(&ev.box_idx) {
        s.pulling_global.remove(&ev.piece);
    }

    match ev.result {
        Ok(bytes) => {
            let now = Instant::now();
            s.piece_failures.remove(&ev.piece);
            s.retry_not_before.remove(&ev.piece);
            s.boxes[ev.box_idx].leased.remove(&ev.piece);
            s.boxes[ev.box_idx].ready_set.remove(&ev.piece);
            s.boxes[ev.box_idx].last_progress_at = now;
            s.staged_acks.push((ev.box_idx, ev.piece));

            // If other boxes co-leased this piece in endgame, remove from their `leased` set
            // immediately and queue `pending_cancel` so they neither fire spurious `box_restarted`
            // warnings nor send duplicate ack + cancel RPCs.
            if let Some(owners) = s.lease_owners.remove(&ev.piece) {
                for other_idx in owners {
                    if other_idx != ev.box_idx {
                        s.boxes[other_idx].leased.remove(&ev.piece);
                        s.boxes[other_idx].ready_set.remove(&ev.piece);
                        if !s.boxes[other_idx].pending_cancel.contains(&ev.piece) {
                            s.boxes[other_idx].pending_cancel.push(ev.piece);
                        }
                        s.boxes[other_idx].notify.notify_one();
                    }
                }
            }

            if s.verified.insert(ev.piece) {
                s.unflushed_verified.insert(ev.piece);
                s.verified_this_run += 1;
                s.bytes_this_run = s.bytes_this_run.saturating_add(bytes);
                s.journal.record_verified_in_memory(ev.piece, bytes);
            }

            debug!(
                box_id = %s.boxes[ev.box_idx].client.name(),
                piece = ev.piece,
                bytes,
                verified_this_run = s.verified_this_run,
                remaining = s.total_remaining(),
                "piece verified and written"
            );
            s.boxes[ev.box_idx].notify.notify_one();
        }
        Err(err) => {
            if cancel.is_cancelled() {
                return;
            }

            let now = Instant::now();
            let box_name = s.boxes[ev.box_idx].client.name().to_string();
            let healthy_boxes = s.healthy_box_count(now);
            let has_peer_boxes = s.boxes.len() > 1 && healthy_boxes > 1;

            match &err {
                HaulError::LocalDisk { .. } => {
                    // Local disk error (e.g. EISDIR / ENOSPC): affects home regardless of remote box.
                    let attempts = {
                        let entry = s.piece_failures.entry(ev.piece).or_insert(0);
                        *entry = entry.saturating_add(1);
                        *entry
                    };
                    if attempts >= MAX_PIECE_FAILURES {
                        abandon_piece(&mut s, ev.piece, &box_name, attempts, &err);
                        return;
                    }
                    s.retry_not_before
                        .insert(ev.piece, now + cfg.retry_cooldown);
                    warn!(
                        box_id = %box_name,
                        piece = ev.piece,
                        attempt = attempts,
                        max_attempts = MAX_PIECE_FAILURES,
                        error = %err,
                        "local disk write failed; cooling down before retry"
                    );
                    s.boxes[ev.box_idx].notify.notify_one();
                }

                HaulError::Sha1Mismatch { .. } => {
                    // Corrupt bytes from remote box: MUST purge-evict on that box so it never seeds bad data!
                    let box_attempts = {
                        let entry = s
                            .box_piece_failures
                            .entry((ev.box_idx, ev.piece))
                            .or_insert(0);
                        *entry = entry.saturating_add(1);
                        *entry
                    };
                    let global_attempts = {
                        let entry = s.piece_failures.entry(ev.piece).or_insert(0);
                        *entry = entry.saturating_add(1);
                        *entry
                    };
                    let max_global = MAX_PIECE_FAILURES.max(s.boxes.len() as u32 + 1);
                    if global_attempts >= max_global {
                        abandon_piece(&mut s, ev.piece, &box_name, global_attempts, &err);
                        return;
                    }

                    s.box_piece_not_before
                        .insert((ev.box_idx, ev.piece), now + cfg.retry_cooldown * 2);
                    if !has_peer_boxes {
                        s.retry_not_before
                            .insert(ev.piece, now + cfg.retry_cooldown);
                    }
                    release_piece_from_box(&mut s, ev.box_idx, ev.piece, ReleaseAction::Purge);
                    warn!(
                        box_id = %box_name,
                        piece = ev.piece,
                        box_attempts,
                        global_attempts,
                        error = %err,
                        "SHA-1 mismatch from remote box; purging corrupt slot and reassigning"
                    );
                    s.notify_idle_boxes(None);
                }

                HaulError::PieceNotFound { .. } => {
                    // Actual HTTP 404: remote slot no longer Ready. Never misclassified from piece ID 404!
                    let box_attempts = {
                        let entry = s
                            .box_piece_failures
                            .entry((ev.box_idx, ev.piece))
                            .or_insert(0);
                        *entry = entry.saturating_add(1);
                        *entry
                    };
                    if !has_peer_boxes || box_attempts >= 2 {
                        let max_attempts = MAX_PIECE_FAILURES.max(s.boxes.len() as u32);
                        let attempts = {
                            let entry = s.piece_failures.entry(ev.piece).or_insert(0);
                            *entry = entry.saturating_add(1);
                            *entry
                        };
                        if attempts >= max_attempts {
                            abandon_piece(&mut s, ev.piece, &box_name, attempts, &err);
                            return;
                        }
                    }
                    s.box_piece_not_before
                        .insert((ev.box_idx, ev.piece), now + cfg.retry_cooldown);
                    release_piece_from_box(&mut s, ev.box_idx, ev.piece, ReleaseAction::Purge);
                    warn!(
                        box_id = %box_name,
                        piece = ev.piece,
                        box_attempts,
                        error = %err,
                        "remote piece returned HTTP 404; returning piece to unassigned pool"
                    );
                    s.notify_idle_boxes(None);
                }

                HaulError::Transport { .. } | HaulError::HttpStatus { .. } => {
                    // Transient transport/proxy/5xx failure: NEVER send ack(purge=true)!
                    let box_attempts = {
                        let entry = s
                            .box_piece_failures
                            .entry((ev.box_idx, ev.piece))
                            .or_insert(0);
                        *entry = entry.saturating_add(1);
                        *entry
                    };

                    if has_peer_boxes {
                        // Fail over to healthy boxes in the fleet before burning global strikes!
                        let total_box_failures: u32 = s
                            .box_piece_failures
                            .iter()
                            .filter(|((_, p), _)| *p == ev.piece)
                            .map(|(_, &c)| c)
                            .sum();
                        let fleet_cap = (s.boxes.len() as u32).saturating_mul(MAX_PIECE_FAILURES);
                        if total_box_failures >= fleet_cap {
                            abandon_piece(&mut s, ev.piece, &box_name, total_box_failures, &err);
                            return;
                        }

                        s.box_piece_not_before
                            .insert((ev.box_idx, ev.piece), now + cfg.retry_cooldown * 2);
                        release_piece_from_box(
                            &mut s,
                            ev.box_idx,
                            ev.piece,
                            ReleaseAction::CancelLease,
                        );
                        warn!(
                            box_id = %box_name,
                            piece = ev.piece,
                            box_attempts,
                            total_box_failures,
                            error = %err,
                            "piece pull failed on box; failing over to healthy peer boxes without purging"
                        );
                        s.notify_idle_boxes(Some(ev.box_idx));
                    } else {
                        // Single healthy box: retry in place WITHOUT purging the already-downloaded remote slot!
                        let attempts = {
                            let entry = s.piece_failures.entry(ev.piece).or_insert(0);
                            *entry = entry.saturating_add(1);
                            *entry
                        };
                        if attempts >= MAX_PIECE_FAILURES {
                            abandon_piece(&mut s, ev.piece, &box_name, attempts, &err);
                            return;
                        }
                        s.retry_not_before
                            .insert(ev.piece, now + cfg.retry_cooldown);
                        warn!(
                            box_id = %box_name,
                            piece = ev.piece,
                            attempt = attempts,
                            max_attempts = MAX_PIECE_FAILURES,
                            cooldown_ms = cfg.retry_cooldown.as_millis() as u64,
                            error = %err,
                            "piece pull failed on sole active box; cooling down before retry (remote slot preserved)"
                        );
                        s.boxes[ev.box_idx].notify.notify_one();
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReleaseAction {
    Purge,
    CancelLease,
}

fn release_piece_from_box(
    s: &mut SchedulerState,
    box_idx: usize,
    piece: u32,
    action: ReleaseAction,
) {
    s.boxes[box_idx].leased.remove(&piece);
    s.boxes[box_idx].ready_set.remove(&piece);
    match action {
        ReleaseAction::Purge => s.boxes[box_idx].pending_purge.push(piece),
        ReleaseAction::CancelLease => {
            if !s.boxes[box_idx].pending_cancel.contains(&piece) {
                s.boxes[box_idx].pending_cancel.push(piece);
            }
        }
    }
    let empty = if let Some(owners) = s.lease_owners.get_mut(&piece) {
        owners.remove(&box_idx);
        owners.is_empty()
    } else {
        true
    };
    if empty {
        s.lease_owners.remove(&piece);
        if !s.verified.contains(&piece)
            && !s.abandoned_pieces.contains(&piece)
            && !s.unassigned.contains(&piece)
        {
            s.unassigned.push_front(piece);
        }
    }
}

fn abandon_piece(
    s: &mut SchedulerState,
    piece: u32,
    box_name: &str,
    attempts: u32,
    err: &HaulError,
) {
    s.retry_not_before.remove(&piece);
    s.unassigned.retain(|&x| x != piece);
    for idx in 0..s.boxes.len() {
        if s.boxes[idx].leased.remove(&piece) {
            s.boxes[idx].ready_set.remove(&piece);
            s.boxes[idx].pending_purge.push(piece);
            s.boxes[idx].notify.notify_one();
        }
    }
    if let Some(owners) = s.lease_owners.remove(&piece) {
        for oidx in owners {
            s.boxes[oidx].leased.remove(&piece);
            s.boxes[oidx].ready_set.remove(&piece);
            if !s.boxes[oidx].pending_purge.contains(&piece) {
                s.boxes[oidx].pending_purge.push(piece);
            }
            s.boxes[oidx].notify.notify_one();
        }
    }
    if s.abandoned_pieces.insert(piece) {
        error!(
            box_id = %box_name,
            piece,
            attempts,
            error = %err,
            "piece failed max attempts; releasing remote leases and moving on"
        );
    }
}

struct FlushRequest {
    generation: u64,
    path: PathBuf,
    state_snap: HaulStateFile,
    staged_acks: Vec<(usize, u32)>,
}

async fn maybe_spawn_journal_flush(
    sched: &Arc<Mutex<SchedulerState>>,
    writer: &Arc<DiskWriter>,
    flush_set: &mut JoinSet<FlushOutcome>,
) {
    let snapshot: Option<FlushRequest> = {
        let mut s = sched.lock().await;
        if s.flush_in_flight || (!s.journal.is_dirty() && s.staged_acks.is_empty()) {
            None
        } else {
            let (cur_gen, path, state_snap) = s.journal.snapshot_for_flush().unwrap_or_else(|| {
                (
                    0,
                    s.journal.path().to_path_buf(),
                    HaulStateFile {
                        infohash: String::new(),
                        verified_pieces: s.journal.verified_pieces().clone(),
                        total_bytes_hauled: s.journal.total_bytes_hauled(),
                    },
                )
            });
            let staged_acks = std::mem::take(&mut s.staged_acks);
            s.flush_in_flight = true;
            Some(FlushRequest {
                generation: cur_gen,
                path,
                state_snap,
                staged_acks,
            })
        }
    };

    let Some(FlushRequest {
        generation,
        path,
        state_snap,
        staged_acks,
    }) = snapshot
    else {
        return;
    };

    let flush_writer = writer.clone();
    let should_write_journal = generation > 0;
    flush_set.spawn(async move {
        let res = tokio::task::spawn_blocking(move || -> Result<(), HaulError> {
            flush_writer.sync_dirty()?;
            if should_write_journal {
                StateJournal::write_durable(&path, &state_snap)?;
            }
            Ok(())
        })
        .await;

        let result = match res {
            Ok(r) => r,
            Err(join_err) => Err(HaulError::local_msg(
                None,
                format!("background durability commit task panicked: {join_err}"),
            )),
        };

        FlushOutcome {
            generation,
            staged_acks,
            result,
        }
    });
}

async fn complete_journal_flush(
    sched: &Arc<Mutex<SchedulerState>>,
    join_res: std::result::Result<FlushOutcome, tokio::task::JoinError>,
) -> Result<()> {
    let outcome = match join_res {
        Ok(o) => o,
        Err(join_err) => {
            sched.lock().await.flush_in_flight = false;
            bail!("journal flush task failed: {join_err}");
        }
    };

    let mut s = sched.lock().await;
    s.flush_in_flight = false;

    match outcome.result {
        Ok(()) => {
            if outcome.generation > 0 {
                s.journal.mark_flushed(outcome.generation);
            }
            let mut notify_boxes = HashSet::new();
            for (box_idx, pid) in outcome.staged_acks {
                s.unflushed_verified.remove(&pid);
                s.boxes[box_idx].pending_ack.push(pid);
                notify_boxes.insert(box_idx);
            }
            for box_idx in notify_boxes {
                s.boxes[box_idx].notify.notify_one();
            }
            Ok(())
        }
        Err(e) => {
            // Preserve staged_acks so no remote slot is acked without durable local state.
            s.staged_acks.extend(outcome.staged_acks);
            Err(e.into())
        }
    }
}

async fn flush_durable_blocking_once(
    sched: &Arc<Mutex<SchedulerState>>,
    writer: &Arc<DiskWriter>,
) -> Result<()> {
    let (maybe_snap, staged) = {
        let mut s = sched.lock().await;
        (
            s.journal.snapshot_for_flush(),
            std::mem::take(&mut s.staged_acks),
        )
    };

    let flush_writer = writer.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<Option<u64>, HaulError> {
        flush_writer.sync_dirty()?;
        if let Some((cur_gen, path, snap)) = maybe_snap {
            StateJournal::write_durable(&path, &snap)?;
            Ok(Some(cur_gen))
        } else {
            Ok(None)
        }
    })
    .await?;

    let mut s = sched.lock().await;
    match res {
        Ok(maybe_gen) => {
            if let Some(cur_gen) = maybe_gen {
                s.journal.mark_flushed(cur_gen);
            }
            for (box_idx, pid) in staged {
                s.unflushed_verified.remove(&pid);
                s.boxes[box_idx].pending_ack.push(pid);
            }
            Ok(())
        }
        Err(e) => {
            s.staged_acks.extend(staged);
            Err(e.into())
        }
    }
}

async fn flush_final_remote_state(sched: &Arc<Mutex<SchedulerState>>) {
    let jobs = {
        let mut s = sched.lock().await;
        let mut out = Vec::with_capacity(s.boxes.len());
        for b in &mut s.boxes {
            let acks = std::mem::take(&mut b.pending_ack);
            let purges = std::mem::take(&mut b.pending_purge);
            let mut cancels = std::mem::take(&mut b.pending_cancel);
            for pid in std::mem::take(&mut b.leased) {
                if !cancels.contains(&pid) && !acks.contains(&pid) && !purges.contains(&pid) {
                    cancels.push(pid);
                }
            }
            if !b.online && acks.is_empty() && purges.is_empty() {
                // Box is currently unreachable/quarantined and holds no un-acked verified work.
                continue;
            }
            out.push((b.client.clone(), acks, purges, cancels));
        }
        out
    };

    futures::future::join_all(
        jobs.into_iter()
            .map(|(client, acks, purges, cancels)| async move {
                let _ = tokio::time::timeout(SHUTDOWN_RPC_TIMEOUT, async {
                    if !acks.is_empty()
                        && let Err(e) = client.ack(acks).await
                    {
                        warn!(box_id = %client.name(), error = %e, "final ack flush failed");
                    }
                    if !purges.is_empty()
                        && let Err(e) = client.ack_with_purge(purges, true).await
                    {
                        warn!(box_id = %client.name(), error = %e, "final purge-ack flush failed");
                    }
                    if !cancels.is_empty() {
                        let cancel_count = cancels.len();
                        match client.lease(Vec::new(), cancels).await {
                            Ok(_) => {
                                debug!(
                                    box_id = %client.name(),
                                    cancelled = cancel_count,
                                    "cancelled remaining active leases on exit"
                                );
                            }
                            Err(e) => {
                                warn!(
                                    box_id = %client.name(),
                                    error = %e,
                                    "final lease cancellation failed"
                                );
                            }
                        }
                    }
                })
                .await;
            }),
    )
    .await;
}

async fn log_progress(
    sched: &Arc<Mutex<SchedulerState>>,
    initial_missing: usize,
    started_at: Instant,
    prev_log_at: Instant,
    prev_log_bytes: u64,
) -> (Instant, u64) {
    let now = Instant::now();
    let s = sched.lock().await;
    let elapsed = now.duration_since(started_at).as_secs_f64().max(0.001);
    let dt = now.duration_since(prev_log_at).as_secs_f64().max(0.001);
    let delta_bytes = s.bytes_this_run.saturating_sub(prev_log_bytes);
    let inst_mib_s = (delta_bytes as f64 / 1_048_576.0) / dt;
    let haul_mib_s = (s.bytes_this_run as f64 / 1_048_576.0) / elapsed;
    let total_swarm_mib_s: f64 = s
        .boxes
        .iter()
        .filter(|b| b.online)
        .map(|b| b.down_bps as f64 / 1_048_576.0)
        .sum();
    let total_peers: usize = s
        .boxes
        .iter()
        .filter(|b| b.online)
        .map(|b| b.active_peers)
        .sum();
    let online_boxes = s.boxes.iter().filter(|b| b.online).count();
    let max_rss_mib: f64 = s
        .boxes
        .iter()
        .filter(|b| b.online)
        .map(|b| b.rss_bytes as f64 / 1_048_576.0)
        .fold(0.0, f64::max);

    info!(
        verified = s.verified_this_run,
        initial_missing,
        remaining = s.total_remaining(),
        failed = s.abandoned_pieces.len(),
        online_boxes = format!("{online_boxes}/{}", s.boxes.len()),
        inst_mib_s = format!("{inst_mib_s:.2}"),
        haul_mib_s = format!("{haul_mib_s:.2}"),
        swarm_mib_s = format!("{total_swarm_mib_s:.2}"),
        peers = total_peers,
        max_box_rss_mib = format!("{max_rss_mib:.1}"),
        "haul progress"
    );
    (now, s.bytes_this_run)
}
