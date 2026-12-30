use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bt_common::api::StatusResponse;
use bt_common::torrent::TorrentMeta;
use rand::seq::SliceRandom;
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::box_client::BoxClient;
use crate::state::StateJournal;
use crate::writer::DiskWriter;

const ENDGAME_THRESHOLD_PIECES: usize = 64;
const MAX_PIECE_FAILURES: u32 = 3;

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

struct PullEvent {
    box_idx: usize,
    piece: u32,
    result: Result<u64>,
}

struct BoxTracker {
    client: BoxClient,
    leased: HashSet<u32>,
    pulling: HashSet<u32>,
    pending_ack: Vec<u32>,
    pending_purge: Vec<u32>,
    slots_total: usize,
    slots_free: usize,
    slots_seeding: usize,
    active_peers: usize,
    down_bps: u64,
    rss_bytes: u64,
    disk_free_bytes: u64,
    uptime_sec: u64,
    consecutive_errors: u32,
}

struct SchedulerState {
    unassigned: VecDeque<u32>,
    verified: HashSet<u32>,
    /// Piece -> set of box indices currently holding a lease (size 1 normally, >1 in tail endgame).
    lease_owners: HashMap<u32, HashSet<usize>>,
    /// Piece -> box index currently pulling it over HTTP.
    pulling_global: HashMap<u32, usize>,
    /// Piece -> number of failed pull/verify/write attempts in this run.
    piece_failures: HashMap<u32, u32>,
    /// Piece -> earliest time to retry after a failed attempt (prevents pinning workers on ready_pieces[0]).
    retry_not_before: HashMap<u32, Instant>,
    /// Pieces that exceeded MAX_PIECE_FAILURES and had their leases released.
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
}

pub struct PreparedBox {
    pub client: BoxClient,
    pub initial_status: StatusResponse,
}

/// Probe every configured box (with startup retries), ensure the matching `.torrent` is loaded,
/// and fetch initial status before mutating any local home qB state.
pub async fn preflight_boxes(
    clients: Vec<BoxClient>,
    expected_infohash: &str,
    torrent_bytes: &[u8],
) -> Result<Vec<PreparedBox>> {
    if clients.is_empty() {
        bail!("at least one --box must be configured");
    }

    let mut prepared = Vec::with_capacity(clients.len());
    for client in clients {
        let health = client
            .health_startup()
            .await
            .with_context(|| format!("box {} unreachable on startup", client.name()))?;
        if !health.loaded {
            info!(box_id = %client.name(), "box has no torrent loaded; uploading .torrent");
            let uploaded = client.upload_torrent(torrent_bytes.to_vec()).await?;
            if uploaded.infohash.as_deref() != Some(expected_infohash) {
                bail!(
                    "box {} loaded mismatched infohash {:?}",
                    client.name(),
                    uploaded.infohash
                );
            }
        } else if health.infohash.as_deref() != Some(expected_infohash) {
            bail!(
                "box {} already loaded different torrent {:?} (expected {})",
                client.name(),
                health.infohash,
                expected_infohash
            );
        }
        let st = client.status().await?;
        info!(
            box_id = %client.name(),
            slots_total = st.slots_total,
            slots_free = st.slots_free,
            ready = st.ready_pieces.len(),
            rss_mib = format!("{:.1}", st.rss_bytes as f64 / 1_048_576.0),
            disk_free_gib = format!("{:.2}", st.disk_free_bytes as f64 / 1_073_741_824.0),
            "box connected"
        );
        prepared.push(PreparedBox {
            client,
            initial_status: st,
        });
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

    // Build initial verified set = home_have U journal_verified.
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
        info!("all {} pieces already verified; nothing to haul", meta.num_pieces());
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

    let boxes: Vec<BoxTracker> = prepared
        .into_iter()
        .map(|p| {
            let st = p.initial_status;
            BoxTracker {
                client: p.client,
                leased: HashSet::new(),
                pulling: HashSet::new(),
                pending_ack: Vec::new(),
                pending_purge: Vec::new(),
                slots_total: st.slots_total,
                slots_free: st.slots_free,
                slots_seeding: st.slots_seeding,
                active_peers: st.active_peers,
                down_bps: st.down_bps,
                rss_bytes: st.rss_bytes,
                disk_free_bytes: st.disk_free_bytes,
                uptime_sec: st.uptime_sec,
                consecutive_errors: 0,
            }
        })
        .collect();

    let sched = Arc::new(Mutex::new(SchedulerState {
        unassigned: VecDeque::from(missing),
        verified,
        lease_owners: HashMap::new(),
        pulling_global: HashMap::new(),
        piece_failures: HashMap::new(),
        retry_not_before: HashMap::new(),
        abandoned_pieces: HashSet::new(),
        boxes,
        journal,
        verified_this_run: 0,
        bytes_this_run: 0,
    }));

    let (ev_tx, mut ev_rx) = mpsc::channel::<PullEvent>(64);
    let started_at = Instant::now();
    let mut last_log = Instant::now();
    let mut prev_log_at = started_at;
    let mut prev_log_bytes = 0u64;
    let mut ticker = tokio::time::interval(cfg.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        // Drain completed pull events before polling boxes again.
        while let Ok(ev) = ev_rx.try_recv() {
            handle_pull_event(&sched, ev, &meta, &cfg, &cancel).await?;
        }

        {
            let s = sched.lock().await;
            if (s.active_remaining() == 0 && s.pulling_global.is_empty()) || s.limit_reached(&cfg) {
                break;
            }
        }

        if cancel.is_cancelled() {
            info!("cancellation requested; stopping haul loop");
            break;
        }

        // Poll each box, reconcile ready pieces, flush acks, top up leases, and spawn pulls.
        let num_boxes = { sched.lock().await.boxes.len() };
        for box_idx in 0..num_boxes {
            if cancel.is_cancelled() {
                break;
            }
            if let Err(e) = step_box(
                box_idx,
                &sched,
                &meta,
                torrent_bytes,
                &writer,
                &cfg,
                &ev_tx,
                &cancel,
            )
            .await
            {
                let mut s = sched.lock().await;
                let b = &mut s.boxes[box_idx];
                b.consecutive_errors += 1;
                warn!(
                    box_id = %b.client.name(),
                    consecutive_errors = b.consecutive_errors,
                    error = %e,
                    "box step error"
                );
            }
        }

        if last_log.elapsed() >= Duration::from_secs(10) {
            (prev_log_at, prev_log_bytes) =
                log_progress(&sched, initial_missing, started_at, prev_log_at, prev_log_bytes)
                    .await;
            last_log = Instant::now();
        }

        tokio::select! {
            _ = cancel.cancelled() => {
                info!("cancellation signal received; draining in-flight pulls");
                break;
            }
            Some(ev) = ev_rx.recv() => {
                handle_pull_event(&sched, ev, &meta, &cfg, &cancel).await?;
            }
            _ = ticker.tick() => {}
        }
    }

    // Flush any pending acks/purges on every box before exiting.
    let num_boxes = { sched.lock().await.boxes.len() };
    for box_idx in 0..num_boxes {
        let (client, acks, purges) = {
            let mut s = sched.lock().await;
            let b = &mut s.boxes[box_idx];
            (
                b.client.clone(),
                std::mem::take(&mut b.pending_ack),
                std::mem::take(&mut b.pending_purge),
            )
        };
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

#[allow(clippy::too_many_arguments)]
async fn step_box(
    box_idx: usize,
    sched: &Arc<Mutex<SchedulerState>>,
    meta: &Arc<TorrentMeta>,
    torrent_bytes: &[u8],
    writer: &Arc<DiskWriter>,
    cfg: &HaulConfig,
    ev_tx: &mpsc::Sender<PullEvent>,
    cancel: &CancellationToken,
) -> Result<()> {
    let client = { sched.lock().await.boxes[box_idx].client.clone() };

    // 1. Flush any verified/purged pieces awaiting ack first to immediately free or rotate NVMe slots.
    let (acks_to_send, purges_to_send) = {
        let mut s = sched.lock().await;
        (
            std::mem::take(&mut s.boxes[box_idx].pending_ack),
            std::mem::take(&mut s.boxes[box_idx].pending_purge),
        )
    };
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
                return Err(e);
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
                return Err(e);
            }
        }
    }

    // 2. Poll box status (auto-reload .torrent if the remote worker restarted empty).
    let mut st = client.status().await?;
    if !st.loaded {
        warn!(
            box_id = %client.name(),
            "box lost loaded torrent (restarted?); re-uploading .torrent"
        );
        client.upload_torrent(torrent_bytes.to_vec()).await?;
        st = client.status().await?;
    }

    // 3. Reconcile ready pieces, pick pull jobs, and compute lease top-ups under lock.
    let mut to_ack_redundant = Vec::new();
    let mut pulls_to_spawn = Vec::new();
    let mut lease_add = Vec::new();
    let mut lease_cancel = Vec::new();

    {
        let mut s = sched.lock().await;
        let prev_uptime = s.boxes[box_idx].uptime_sec;
        let box_restarted = !s.boxes[box_idx].leased.is_empty()
            && (st.uptime_sec < prev_uptime
                || (st.slots_downloading + st.slots_ready + st.lease_queued == 0
                    && s.boxes[box_idx].pulling.is_empty()));

        s.boxes[box_idx].consecutive_errors = 0;
        s.boxes[box_idx].slots_total = st.slots_total;
        s.boxes[box_idx].slots_free = st.slots_free;
        s.boxes[box_idx].slots_seeding = st.slots_seeding;
        s.boxes[box_idx].active_peers = st.active_peers;
        s.boxes[box_idx].down_bps = st.down_bps;
        s.boxes[box_idx].rss_bytes = st.rss_bytes;
        s.boxes[box_idx].disk_free_bytes = st.disk_free_bytes;
        s.boxes[box_idx].uptime_sec = st.uptime_sec;

        if box_restarted {
            let mut resync: Vec<u32> = s.boxes[box_idx]
                .leased
                .iter()
                .copied()
                .filter(|pid| {
                    !s.verified.contains(pid)
                        && !s.abandoned_pieces.contains(pid)
                        && !s.boxes[box_idx].pulling.contains(pid)
                })
                .collect();
            resync.sort_unstable();
            warn!(
                box_id = %s.boxes[box_idx].client.name(),
                prev_uptime,
                uptime_sec = st.uptime_sec,
                resynced = resync.len(),
                "box slot table reset detected; re-syncing active leases"
            );
            lease_add.extend(resync);
        }

        let now = Instant::now();
        for &pid in &st.ready_pieces {
            if s.verified.contains(&pid) || s.abandoned_pieces.contains(&pid) {
                to_ack_redundant.push(pid);
                continue;
            }
            if s.retry_not_before.get(&pid).is_some_and(|&until| now < until) {
                continue;
            }
            if s.boxes[box_idx].pulling.len() + pulls_to_spawn.len() >= cfg.workers_per_box {
                break;
            }
            if s.pulling_global.contains_key(&pid) {
                continue;
            }
            // If this ready piece wasn't in our lease map (e.g. leftover from a prior run), claim it.
            s.unassigned.retain(|&x| x != pid);
            s.boxes[box_idx].leased.insert(pid);
            s.lease_owners.entry(pid).or_default().insert(box_idx);
            s.boxes[box_idx].pulling.insert(pid);
            s.pulling_global.insert(pid, box_idx);
            pulls_to_spawn.push(pid);
        }

        // Compute desired active lease size for this box.
        let effective_target = cfg.lease_target.min(st.slots_total.max(1));
        let limit_cap = cfg.limit_pieces.map(|lim| {
            lim.saturating_sub(s.verified_this_run + s.lease_owners.len())
        });

        let current_leased = s.boxes[box_idx].leased.len();
        let mut want_more = effective_target.saturating_sub(current_leased);
        if let Some(cap) = limit_cap {
            want_more = want_more.min(cap);
        }

        // First assign disjoint unassigned pieces.
        while want_more > 0 {
            let Some(pid) = s.unassigned.pop_front() else {
                break;
            };
            if s.verified.contains(&pid) || s.abandoned_pieces.contains(&pid) {
                continue;
            }
            s.boxes[box_idx].leased.insert(pid);
            s.lease_owners.entry(pid).or_default().insert(box_idx);
            lease_add.push(pid);
            want_more -= 1;
        }

        // Tail endgame work-stealing: if unassigned is empty, remaining < threshold, and this box has reclaimable slots.
        let avail_slots = s.boxes[box_idx].slots_free + s.boxes[box_idx].slots_seeding;
        if s.unassigned.is_empty()
            && want_more > 0
            && s.lease_owners.len() <= ENDGAME_THRESHOLD_PIECES
            && avail_slots > 0
        {
            let candidates: Vec<u32> = s
                .lease_owners
                .keys()
                .copied()
                .filter(|pid| {
                    !s.verified.contains(pid)
                        && !s.abandoned_pieces.contains(pid)
                        && !s.boxes[box_idx].leased.contains(pid)
                        && !s.pulling_global.contains_key(pid)
                })
                .take(want_more.min(avail_slots))
                .collect();
            for pid in candidates {
                s.boxes[box_idx].leased.insert(pid);
                s.lease_owners.entry(pid).or_default().insert(box_idx);
                lease_add.push(pid);
            }
        }

        // Cancel any leases that became verified or abandoned via another box.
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
            lease_cancel.push(pid);
        }
    }

    if !to_ack_redundant.is_empty() {
        let _ = client.ack(to_ack_redundant).await;
    }

    if !lease_add.is_empty() || !lease_cancel.is_empty() {
        client.lease(lease_add, lease_cancel).await?;
    }

    // 4. Spawn async HTTP pull tasks for ready pieces.
    for pid in pulls_to_spawn {
        let Some(expected_len) = meta.piece_actual_length(pid) else {
            continue;
        };
        let pull_client = client.clone();
        let pull_writer = writer.clone();
        let tx = ev_tx.clone();
        let task_cancel = cancel.clone();
        tokio::spawn(async move {
            let res = tokio::select! {
                _ = task_cancel.cancelled() => Err(anyhow::anyhow!("cancelled")),
                r = pull_and_write(pull_client, pull_writer, pid, expected_len) => r,
            };
            let _ = tx
                .send(PullEvent {
                    box_idx,
                    piece: pid,
                    result: res,
                })
                .await;
        });
    }

    Ok(())
}

async fn pull_and_write(
    client: BoxClient,
    writer: Arc<DiskWriter>,
    piece: u32,
    expected_len: u64,
) -> Result<u64> {
    let data = client.fetch_piece(piece, expected_len).await?;
    let bytes = data.len() as u64;
    tokio::task::spawn_blocking(move || writer.verify_and_write_piece(piece, &data))
        .await
        .context("blocking disk writer task panicked")??;
    Ok(bytes)
}

async fn handle_pull_event(
    sched: &Arc<Mutex<SchedulerState>>,
    ev: PullEvent,
    _meta: &TorrentMeta,
    cfg: &HaulConfig,
    cancel: &CancellationToken,
) -> Result<()> {
    let mut s = sched.lock().await;
    s.boxes[ev.box_idx].pulling.remove(&ev.piece);
    if s.pulling_global.get(&ev.piece) == Some(&ev.box_idx) {
        s.pulling_global.remove(&ev.piece);
    }

    match ev.result {
        Ok(bytes) => {
            s.piece_failures.remove(&ev.piece);
            s.retry_not_before.remove(&ev.piece);
            s.boxes[ev.box_idx].leased.remove(&ev.piece);
            s.boxes[ev.box_idx].pending_ack.push(ev.piece);

            // If other boxes co-leased this piece in tail endgame, queue them for cancel/ack.
            if let Some(owners) = s.lease_owners.remove(&ev.piece) {
                for other_idx in owners {
                    if other_idx != ev.box_idx {
                        s.boxes[other_idx].pending_ack.push(ev.piece);
                    }
                }
            }

            if s.verified.insert(ev.piece) {
                s.verified_this_run += 1;
                s.bytes_this_run = s.bytes_this_run.saturating_add(bytes);
                s.journal.record_verified(ev.piece, bytes)?;
            }
            debug!(
                box_id = %s.boxes[ev.box_idx].client.name(),
                piece = ev.piece,
                bytes,
                verified_this_run = s.verified_this_run,
                remaining = s.total_remaining(),
                "piece verified and written"
            );
        }
        Err(e) => {
            if cancel.is_cancelled() {
                return Ok(());
            }

            let box_name = s.boxes[ev.box_idx].client.name().to_string();
            let attempts = {
                let entry = s.piece_failures.entry(ev.piece).or_insert(0);
                *entry = entry.saturating_add(1);
                *entry
            };

            if attempts >= MAX_PIECE_FAILURES {
                s.retry_not_before.remove(&ev.piece);
                s.unassigned.retain(|&x| x != ev.piece);
                s.boxes[ev.box_idx].leased.remove(&ev.piece);
                s.boxes[ev.box_idx].pending_purge.push(ev.piece);
                if let Some(owners) = s.lease_owners.remove(&ev.piece) {
                    for other_idx in owners {
                        if other_idx != ev.box_idx {
                            s.boxes[other_idx].leased.remove(&ev.piece);
                            s.boxes[other_idx].pending_purge.push(ev.piece);
                        }
                    }
                }
                if s.abandoned_pieces.insert(ev.piece) {
                    error!(
                        box_id = %box_name,
                        piece = ev.piece,
                        attempts,
                        error = %e,
                        "piece failed max attempts; releasing lease and moving on"
                    );
                }
                return Ok(());
            }

            s.retry_not_before
                .insert(ev.piece, Instant::now() + cfg.retry_cooldown);
            warn!(
                box_id = %box_name,
                piece = ev.piece,
                attempt = attempts,
                max_attempts = MAX_PIECE_FAILURES,
                cooldown_ms = cfg.retry_cooldown.as_millis() as u64,
                error = %e,
                "piece pull/verify failed; cooling down before retry"
            );

            // If SHA-1 mismatch or 404, purge-evict on box (never seed bad bytes!) and return to unassigned pool.
            let msg = format!("{e:#}");
            if msg.contains("SHA-1 mismatch") || msg.contains("404") {
                s.boxes[ev.box_idx].leased.remove(&ev.piece);
                s.boxes[ev.box_idx].pending_purge.push(ev.piece);
                if let Some(owners) = s.lease_owners.get_mut(&ev.piece) {
                    owners.remove(&ev.box_idx);
                    if owners.is_empty() {
                        s.lease_owners.remove(&ev.piece);
                        if !s.verified.contains(&ev.piece) && !s.abandoned_pieces.contains(&ev.piece)
                        {
                            s.unassigned.push_back(ev.piece);
                        }
                    }
                }
            }
        }
    }
    Ok(())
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
        .map(|b| b.down_bps as f64 / 1_048_576.0)
        .sum();
    let total_peers: usize = s.boxes.iter().map(|b| b.active_peers).sum();
    let max_rss_mib: f64 = s
        .boxes
        .iter()
        .map(|b| b.rss_bytes as f64 / 1_048_576.0)
        .fold(0.0, f64::max);

    info!(
        verified = s.verified_this_run,
        initial_missing,
        remaining = s.total_remaining(),
        failed = s.abandoned_pieces.len(),
        inst_mib_s = format!("{inst_mib_s:.2}"),
        haul_mib_s = format!("{haul_mib_s:.2}"),
        swarm_mib_s = format!("{total_swarm_mib_s:.2}"),
        peers = total_peers,
        max_box_rss_mib = format!("{max_rss_mib:.1}"),
        "haul progress"
    );
    (now, s.bytes_this_run)
}
