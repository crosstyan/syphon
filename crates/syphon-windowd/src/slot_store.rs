use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result, anyhow, bail};
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{ManagedTorrentShared, TorrentMetadata};
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;
use syphon_common::torrent::TorrentMeta;
use tokio::sync::Notify;
use tracing::{debug, trace, warn};

const ZERO_CHUNK_LEN: usize = 64 * 1024;
static ZERO_BUF: [u8; ZERO_CHUNK_LEN] = [0u8; ZERO_CHUNK_LEN];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotPhase {
    Downloading,
    Ready,
    Seeding,
}

#[derive(Debug, Clone)]
struct SlotEntry {
    slot_idx: usize,
    phase: SlotPhase,
    seed_only: bool,
    active_readers: usize,
    evict_pending: bool,
}

#[derive(Debug, Default)]
struct SlotTable {
    free_slots: Vec<usize>,
    /// Slots removed from `active` on `SlotReadGuard::drop` awaiting hole-punch / zero-scrub
    /// before being returned to `free_slots`.
    pending_scrub_slots: Vec<usize>,
    active: HashMap<u32, SlotEntry>,
    /// FIFO/LRU ring of already-acked (or seed-only) pieces kept resident in NVMe slots for swarm seeding
    /// until evicted on demand by a new lease or explicit `purge()`.
    seeding_lru: VecDeque<u32>,
    leased_queue: VecDeque<u32>,
    leased_set: HashSet<u32>,
    seed_only_queued: HashSet<u32>,
    deferred_torrent_evicts: Vec<u32>,
}

struct SlotStoreInner {
    path: PathBuf,
    file: File,
    slots_total: usize,
    retain_acked: bool,
    piece_len: u64,
    total_size: u64,
    num_pieces: u32,
    piece_hashes: Vec<[u8; 20]>,
    file_offsets: Vec<u64>,
    table: RwLock<SlotTable>,
    /// Per-slot I/O locks. Lock order: `table` -> `slot_io_locks[slot_idx]` (never reverse).
    /// `pread_exact` and `pwrite_all` hold a read guard during disk I/O; `scrub_slot` acquires a
    /// write guard after removing the slot from `table.active` and before pushing it to `free_slots`.
    slot_io_locks: Vec<RwLock<()>>,
    punch_hole_unsupported_logged: AtomicBool,
    deferred_notify: Arc<Notify>,
}

#[derive(Clone)]
pub struct SlotStore {
    inner: Arc<SlotStoreInner>,
}

#[derive(Debug, Clone, Copy)]
pub struct SlotCounts {
    pub slots_total: usize,
    pub slots_free: usize,
    pub slots_downloading: usize,
    pub slots_ready: usize,
    pub slots_seeding: usize,
    pub lease_queued: usize,
}

#[derive(Debug)]
pub struct LeasePlan {
    pub evicted_pieces: Vec<u32>,
    pub reclaim_slots: Vec<usize>,
}

#[derive(Debug)]
pub struct AckPlan {
    pub evicted_pieces: Vec<u32>,
    pub reclaim_slots: Vec<usize>,
    pub acked: usize,
    pub deferred: usize,
}

#[derive(Debug)]
pub struct PurgePlan {
    pub evicted_pieces: Vec<u32>,
    pub reclaim_slots: Vec<usize>,
    pub purged: usize,
}

pub struct SlotReadGuard {
    store: SlotStore,
    piece: u32,
    slot_idx: usize,
    actual_len: u64,
    expected_sha1: [u8; 20],
}

impl SlotReadGuard {
    pub fn actual_len(&self) -> u64 {
        self.actual_len
    }

    pub fn expected_sha1_hex(&self) -> String {
        hex::encode(self.expected_sha1)
    }

    pub fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        if offset.saturating_add(buf.len() as u64) > self.actual_len {
            bail!(
                "slot read out of bounds: piece={} offset={} len={} actual_len={}",
                self.piece,
                offset,
                buf.len(),
                self.actual_len
            );
        }
        let disk_off = (self.slot_idx as u64) * self.store.inner.piece_len + offset;
        let _io = self.store.inner.slot_io_locks[self.slot_idx].read();
        self.store
            .inner
            .file
            .read_exact_at(buf, disk_off)
            .with_context(|| {
                format!(
                    "pread failed for piece {} slot {} at off {}",
                    self.piece, self.slot_idx, disk_off
                )
            })
    }
}

impl Drop for SlotReadGuard {
    fn drop(&mut self) {
        self.store.fadvise_dontneed(self.slot_idx, self.actual_len);
        let mut notify = false;
        {
            let mut t = self.store.inner.table.write();
            let finish_evict = if let Some(entry) = t.active.get_mut(&self.piece) {
                entry.active_readers = entry.active_readers.saturating_sub(1);
                entry.active_readers == 0 && entry.evict_pending
            } else {
                false
            };
            if finish_evict && let Some(entry) = t.active.remove(&self.piece) {
                // Stage slot in `pending_scrub_slots` rather than `free_slots` so it is guaranteed
                // to be hole-punched / zero-filled BEFORE any new piece can claim it.
                t.pending_scrub_slots.push(entry.slot_idx);
                t.deferred_torrent_evicts.push(self.piece);
                notify = true;
            }
        }
        if notify {
            self.store.inner.deferred_notify.notify_one();
        }
    }
}

impl SlotStore {
    pub fn new(cache_path: PathBuf, slots_total: usize, meta: &TorrentMeta) -> Result<Self> {
        Self::new_with_opts(cache_path, slots_total, meta, true)
    }

    pub fn new_with_opts(
        cache_path: PathBuf,
        slots_total: usize,
        meta: &TorrentMeta,
        retain_acked: bool,
    ) -> Result<Self> {
        Self::new_with_notify(
            cache_path,
            slots_total,
            meta,
            retain_acked,
            Arc::new(Notify::new()),
        )
    }

    pub fn new_with_notify(
        cache_path: PathBuf,
        slots_total: usize,
        meta: &TorrentMeta,
        retain_acked: bool,
        deferred_notify: Arc<Notify>,
    ) -> Result<Self> {
        if slots_total == 0 {
            bail!("slots_total must be > 0");
        }
        if let Some(parent) = cache_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create cache dir {}", parent.display()))?;
        }
        // Truncate on fresh SlotStore creation so leftover physical extents from prior runs are
        // released immediately and every newly sparsely-extended slot reads back clean zeroes.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&cache_path)
            .with_context(|| format!("failed to open slot cache {}", cache_path.display()))?;

        // Sparse ftruncate: logical capacity = slots_total * piece_len, 0 initial allocated blocks.
        let logical_bytes = (slots_total as u64)
            .checked_mul(meta.piece_length)
            .ok_or_else(|| anyhow!("slot cache size overflow"))?;
        file.set_len(logical_bytes).with_context(|| {
            format!(
                "failed to ftruncate slot cache {} to {} bytes",
                cache_path.display(),
                logical_bytes
            )
        })?;

        let free_slots: Vec<usize> = (0..slots_total).rev().collect();
        let file_offsets: Vec<u64> = meta.files.iter().map(|f| f.offset).collect();
        let slot_io_locks = (0..slots_total).map(|_| RwLock::new(())).collect();

        Ok(Self {
            inner: Arc::new(SlotStoreInner {
                path: cache_path,
                file,
                slots_total,
                retain_acked,
                piece_len: meta.piece_length,
                total_size: meta.total_size,
                num_pieces: meta.num_pieces(),
                piece_hashes: meta.piece_hashes.clone(),
                file_offsets,
                table: RwLock::new(SlotTable {
                    free_slots,
                    ..Default::default()
                }),
                slot_io_locks,
                punch_hole_unsupported_logged: AtomicBool::new(false),
                deferred_notify,
            }),
        })
    }

    pub fn cache_path(&self) -> &Path {
        &self.inner.path
    }

    pub fn deferred_notify(&self) -> &Arc<Notify> {
        &self.inner.deferred_notify
    }

    pub fn piece_actual_len(&self, piece: u32) -> Option<u64> {
        if piece >= self.inner.num_pieces {
            return None;
        }
        let start = u64::from(piece) * self.inner.piece_len;
        Some(
            self.inner
                .total_size
                .saturating_sub(start)
                .min(self.inner.piece_len),
        )
    }

    pub fn counts_and_ready(&self) -> (SlotCounts, Vec<u32>) {
        let t = self.inner.table.read();
        let mut ready_pieces = Vec::new();
        let mut downloading = 0usize;
        let mut seeding = 0usize;
        for (&pid, entry) in &t.active {
            if entry.evict_pending {
                continue;
            }
            match entry.phase {
                SlotPhase::Downloading => downloading += 1,
                SlotPhase::Ready => ready_pieces.push(pid),
                SlotPhase::Seeding => seeding += 1,
            }
        }
        ready_pieces.sort_unstable();
        let counts = SlotCounts {
            slots_total: self.inner.slots_total,
            slots_free: t.free_slots.len(),
            slots_downloading: downloading,
            slots_ready: ready_pieces.len(),
            slots_seeding: seeding,
            lease_queued: t.leased_queue.len(),
        };
        (counts, ready_pieces)
    }

    /// Phase 1 of lease update: remove cancelled pieces and pre-evict enough `Seeding` slots to
    /// cover queued leases, returning `LeasePlan` so callers can evict pieces in `librqbit`
    /// *before* `finish_reclaim` scrubs slots and promotes new downloads.
    pub fn begin_lease(&self, add: &[u32], cancel: &[u32], seed_only: bool) -> LeasePlan {
        let mut t = self.inner.table.write();
        let mut reclaim_slots = std::mem::take(&mut t.pending_scrub_slots);
        let mut evicted_pieces = std::mem::take(&mut t.deferred_torrent_evicts);

        for &pid in cancel {
            if t.leased_set.remove(&pid) {
                t.leased_queue.retain(|&x| x != pid);
            }
            t.seed_only_queued.remove(&pid);
            t.seeding_lru.retain(|&x| x != pid);
            if let Some(entry) = t.active.get_mut(&pid) {
                if entry.active_readers == 0 {
                    let slot_idx = entry.slot_idx;
                    t.active.remove(&pid);
                    reclaim_slots.push(slot_idx);
                    evicted_pieces.push(pid);
                } else {
                    entry.evict_pending = true;
                }
            }
        }

        for &pid in add {
            if pid >= self.inner.num_pieces {
                continue;
            }
            if let Some(entry) = t.active.get_mut(&pid) {
                if entry.evict_pending {
                    // Only verified Ready/Seeding pieces can have active_readers > 0 (`evict_pending`).
                    // Revive in-place if verified; otherwise enqueue for promotion once eviction completes.
                    if entry.phase != SlotPhase::Downloading {
                        entry.evict_pending = false;
                        if seed_only {
                            entry.phase = SlotPhase::Seeding;
                            entry.seed_only = true;
                            if !t.seeding_lru.contains(&pid) {
                                t.seeding_lru.push_back(pid);
                            }
                        } else {
                            entry.phase = SlotPhase::Ready;
                            entry.seed_only = false;
                            t.seeding_lru.retain(|&x| x != pid);
                        }
                    } else if !t.leased_set.contains(&pid) {
                        t.leased_set.insert(pid);
                        t.leased_queue.push_back(pid);
                        if seed_only {
                            t.seed_only_queued.insert(pid);
                        }
                    }
                    continue;
                }

                if !seed_only && entry.phase == SlotPhase::Seeding {
                    // Already resident in seeding window; promote directly back to ready!
                    entry.phase = SlotPhase::Ready;
                    entry.seed_only = false;
                    t.seeding_lru.retain(|&x| x != pid);
                } else if seed_only && entry.phase == SlotPhase::Ready {
                    entry.phase = SlotPhase::Seeding;
                    entry.seed_only = true;
                    if !t.seeding_lru.contains(&pid) {
                        t.seeding_lru.push_back(pid);
                    }
                } else if seed_only && entry.phase == SlotPhase::Downloading {
                    entry.seed_only = true;
                }
                continue;
            }
            if t.leased_set.contains(&pid) {
                if seed_only {
                    t.seed_only_queued.insert(pid);
                }
                continue;
            }
            t.leased_set.insert(pid);
            t.leased_queue.push_back(pid);
            if seed_only {
                t.seed_only_queued.insert(pid);
            }
        }

        preclaim_seeding_deficit_locked(&mut t, &mut reclaim_slots, &mut evicted_pieces);

        LeasePlan {
            evicted_pieces,
            reclaim_slots,
        }
    }

    /// Phase 1 of piece acknowledgement.
    pub fn begin_ack(&self, pieces: &[u32], purge: bool) -> AckPlan {
        let mut t = self.inner.table.write();
        let mut reclaim_slots = std::mem::take(&mut t.pending_scrub_slots);
        let mut evicted_pieces = std::mem::take(&mut t.deferred_torrent_evicts);
        let mut acked = 0usize;
        let mut deferred = 0usize;

        let keep_for_seeding = self.inner.retain_acked && !purge;
        for &pid in pieces {
            if t.leased_set.remove(&pid) {
                t.leased_queue.retain(|&x| x != pid);
            }
            if let Some(entry) = t.active.get_mut(&pid) {
                if keep_for_seeding && entry.phase == SlotPhase::Ready && !entry.evict_pending {
                    entry.phase = SlotPhase::Seeding;
                    if !t.seeding_lru.contains(&pid) {
                        t.seeding_lru.push_back(pid);
                    }
                    acked += 1;
                } else if keep_for_seeding && entry.phase == SlotPhase::Seeding {
                    continue;
                } else if entry.active_readers > 0 {
                    entry.evict_pending = true;
                    t.seeding_lru.retain(|&x| x != pid);
                    deferred += 1;
                } else {
                    let slot_idx = entry.slot_idx;
                    t.active.remove(&pid);
                    t.seeding_lru.retain(|&x| x != pid);
                    reclaim_slots.push(slot_idx);
                    evicted_pieces.push(pid);
                    acked += 1;
                }
            }
        }

        preclaim_seeding_deficit_locked(&mut t, &mut reclaim_slots, &mut evicted_pieces);

        AckPlan {
            evicted_pieces,
            reclaim_slots,
            acked,
            deferred,
        }
    }

    /// Phase 1 of slot purge. When `include_active` is true, also cancels `leased_queue` and
    /// evicts `Downloading` and `Ready` slots in addition to `Seeding` slots.
    pub fn begin_purge(&self, include_active: bool) -> PurgePlan {
        let mut t = self.inner.table.write();
        let mut reclaim_slots = std::mem::take(&mut t.pending_scrub_slots);
        let mut evicted_pieces = std::mem::take(&mut t.deferred_torrent_evicts);
        let mut purged = 0usize;

        if include_active {
            purged += t.leased_queue.len();
            t.leased_queue.clear();
            t.leased_set.clear();
            t.seed_only_queued.clear();
        }
        t.seeding_lru.clear();

        let target_pids: Vec<u32> = t
            .active
            .iter()
            .filter(|(_, e)| !e.evict_pending && (include_active || e.phase == SlotPhase::Seeding))
            .map(|(&pid, _)| pid)
            .collect();

        for pid in target_pids {
            if let Some(entry) = t.active.get_mut(&pid) {
                if entry.active_readers > 0 {
                    entry.evict_pending = true;
                } else {
                    let slot_idx = entry.slot_idx;
                    t.active.remove(&pid);
                    reclaim_slots.push(slot_idx);
                    evicted_pieces.push(pid);
                    purged += 1;
                }
            }
        }

        if !include_active {
            preclaim_seeding_deficit_locked(&mut t, &mut reclaim_slots, &mut evicted_pieces);
        }

        PurgePlan {
            evicted_pieces,
            reclaim_slots,
            purged,
        }
    }

    /// Drain deferred reader-drop evictions if any are pending.
    /// Must only be called by the serialized controller (`ctrl_mu`).
    pub fn begin_deferred_flush(&self) -> Option<(Vec<u32>, Vec<usize>)> {
        let mut t = self.inner.table.write();
        if t.deferred_torrent_evicts.is_empty() && t.pending_scrub_slots.is_empty() {
            return None;
        }
        let mut evicted = std::mem::take(&mut t.deferred_torrent_evicts);
        let mut reclaim_slots = std::mem::take(&mut t.pending_scrub_slots);
        preclaim_seeding_deficit_locked(&mut t, &mut reclaim_slots, &mut evicted);
        Some((evicted, reclaim_slots))
    }

    /// Phase 2 of lease/ack/purge/deferred-flush: hole-punch (or zero-fill) `reclaim_slots`
    /// under exclusive per-slot I/O locks, return them to `free_slots`, and promote waiting
    /// `leased_queue` pieces. Safe to run on `tokio::task::spawn_blocking`.
    pub fn finish_reclaim(&self, reclaim_slots: Vec<usize>) -> (HashSet<u32>, SlotCounts) {
        for &slot_idx in &reclaim_slots {
            let _excl = self.inner.slot_io_locks[slot_idx].write();
            self.scrub_slot(slot_idx);
        }

        let mut t = self.inner.table.write();
        t.free_slots.extend(reclaim_slots);
        promote_from_free_locked(&mut t);
        let selected = active_selected_locked(&t);
        let counts = counts_locked(&t, self.inner.slots_total);
        (selected, counts)
    }

    /// Synchronous convenience wrapper for unit tests: `begin_lease` + `finish_reclaim`.
    pub fn apply_lease(
        &self,
        add: &[u32],
        cancel: &[u32],
        seed_only: bool,
    ) -> (HashSet<u32>, Vec<u32>, Vec<u32>, SlotCounts) {
        let plan = self.begin_lease(add, cancel, seed_only);
        let (selected, counts) = self.finish_reclaim(plan.reclaim_slots);
        (selected, plan.evicted_pieces, Vec::new(), counts)
    }

    /// Synchronous convenience wrapper for unit tests: `begin_ack` + `finish_reclaim`.
    pub fn apply_ack(
        &self,
        pieces: &[u32],
        purge: bool,
    ) -> (Vec<u32>, usize, usize, HashSet<u32>, SlotCounts) {
        let plan = self.begin_ack(pieces, purge);
        let (selected, counts) = self.finish_reclaim(plan.reclaim_slots);
        (
            plan.evicted_pieces,
            plan.acked,
            plan.deferred,
            selected,
            counts,
        )
    }

    /// Synchronous convenience wrapper: purge seeding slots only.
    pub fn purge_seeding(&self) -> (Vec<u32>, HashSet<u32>, SlotCounts) {
        let (evicted, _purged, selected, counts) = self.purge(false);
        (evicted, selected, counts)
    }

    /// Synchronous convenience wrapper: `begin_purge` + `finish_reclaim`.
    pub fn purge(&self, include_active: bool) -> (Vec<u32>, usize, HashSet<u32>, SlotCounts) {
        let plan = self.begin_purge(include_active);
        let (selected, counts) = self.finish_reclaim(plan.reclaim_slots);
        (plan.evicted_pieces, plan.purged, selected, counts)
    }

    pub fn acquire_reader(&self, piece: u32) -> Option<SlotReadGuard> {
        let actual_len = self.piece_actual_len(piece)?;
        let expected_sha1 = *self.inner.piece_hashes.get(piece as usize)?;
        let mut t = self.inner.table.write();
        let entry = t.active.get_mut(&piece)?;
        if entry.phase == SlotPhase::Downloading || entry.evict_pending {
            return None;
        }
        entry.active_readers += 1;
        let slot_idx = entry.slot_idx;
        drop(t);
        Some(SlotReadGuard {
            store: self.clone(),
            piece,
            slot_idx,
            actual_len,
            expected_sha1,
        })
    }

    /// Deallocate disk blocks for `slot_idx` via `fallocate(FALLOC_FL_PUNCH_HOLE)`, falling back
    /// to explicit zero-fill writes if hole-punching is unsupported so reused slots (and BEP-47
    /// padding ranges skipped by `librqbit` writes) never leak stale bytes.
    fn scrub_slot(&self, slot_idx: usize) {
        let base_off = (slot_idx as u64) * self.inner.piece_len;
        let len = self.inner.piece_len;
        let fd = self.inner.file.as_raw_fd();
        // SAFETY: valid file descriptor, byte-aligned offset & length within file bounds.
        let rc = unsafe {
            libc::fallocate(
                fd,
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                base_off as libc::off_t,
                len as libc::off_t,
            )
        };
        if rc == 0 {
            return;
        }

        let err = std::io::Error::last_os_error();
        let raw = err.raw_os_error().unwrap_or_default();
        if raw == libc::EOPNOTSUPP || raw == libc::ENOSYS {
            if !self
                .inner
                .punch_hole_unsupported_logged
                .swap(true, Ordering::Relaxed)
            {
                debug!(
                    path = %self.inner.path.display(),
                    "filesystem does not support FALLOC_FL_PUNCH_HOLE; using explicit zero-fill fallback"
                );
            }
        } else {
            warn!(slot_idx, %err, "fallocate PUNCH_HOLE failed; falling back to zero-fill");
        }

        let mut written = 0u64;
        while written < len {
            let take = usize::try_from((len - written).min(ZERO_CHUNK_LEN as u64)).unwrap();
            if let Err(e) = self
                .inner
                .file
                .write_all_at(&ZERO_BUF[..take], base_off + written)
            {
                warn!(slot_idx, error = %e, "zero-fill fallback write failed");
                break;
            }
            written += take as u64;
        }
    }

    fn fadvise_dontneed(&self, slot_idx: usize, len: u64) {
        let off = (slot_idx as u64 * self.inner.piece_len) as libc::off_t;
        let fd = self.inner.file.as_raw_fd();
        // SAFETY: valid file descriptor and advisory page-cache hint.
        let rc =
            unsafe { libc::posix_fadvise(fd, off, len as libc::off_t, libc::POSIX_FADV_DONTNEED) };
        if rc != 0 {
            trace!(
                slot_idx,
                rc, "posix_fadvise POSIX_FADV_DONTNEED returned non-zero"
            );
        }
    }
}

fn pop_evictable_seeding_slot_locked(
    t: &mut SlotTable,
    reclaim_slots: &mut Vec<usize>,
    evicted_pieces: &mut Vec<u32>,
) -> bool {
    let mut skipped = Vec::new();
    let mut evicted = false;
    while let Some(old_pid) = t.seeding_lru.pop_front() {
        let Some(entry) = t.active.get(&old_pid) else {
            continue;
        };
        if entry.phase != SlotPhase::Seeding || entry.evict_pending {
            continue;
        }
        if entry.active_readers > 0 {
            skipped.push(old_pid);
            continue;
        }
        if let Some(removed) = t.active.remove(&old_pid) {
            reclaim_slots.push(removed.slot_idx);
            evicted_pieces.push(old_pid);
            evicted = true;
            break;
        }
    }
    for pid in skipped.into_iter().rev() {
        t.seeding_lru.push_front(pid);
    }
    evicted
}

fn preclaim_seeding_deficit_locked(
    t: &mut SlotTable,
    reclaim_slots: &mut Vec<usize>,
    evicted_pieces: &mut Vec<u32>,
) {
    let available = t.free_slots.len() + reclaim_slots.len();
    let deficit = t.leased_queue.len().saturating_sub(available);
    for _ in 0..deficit {
        if !pop_evictable_seeding_slot_locked(t, reclaim_slots, evicted_pieces) {
            break;
        }
    }
}

fn promote_from_free_locked(t: &mut SlotTable) {
    while let Some(pid) = t.leased_queue.front().copied() {
        let Some(slot_idx) = t.free_slots.pop() else {
            break;
        };
        t.leased_queue.pop_front();
        t.leased_set.remove(&pid);
        let seed_only = t.seed_only_queued.remove(&pid);
        if t.active.contains_key(&pid) {
            t.free_slots.push(slot_idx);
            continue;
        }
        t.active.insert(
            pid,
            SlotEntry {
                slot_idx,
                phase: SlotPhase::Downloading,
                seed_only,
                active_readers: 0,
                evict_pending: false,
            },
        );
    }
}

fn active_selected_locked(t: &SlotTable) -> HashSet<u32> {
    t.active
        .iter()
        .filter(|(_, e)| !e.evict_pending)
        .map(|(&pid, _)| pid)
        .collect()
}

fn counts_locked(t: &SlotTable, slots_total: usize) -> SlotCounts {
    let mut ready = 0usize;
    let mut downloading = 0usize;
    let mut seeding = 0usize;
    for entry in t.active.values() {
        if entry.evict_pending {
            continue;
        }
        match entry.phase {
            SlotPhase::Downloading => downloading += 1,
            SlotPhase::Ready => ready += 1,
            SlotPhase::Seeding => seeding += 1,
        }
    }
    SlotCounts {
        slots_total,
        slots_free: t.free_slots.len(),
        slots_downloading: downloading,
        slots_ready: ready,
        slots_seeding: seeding,
        lease_queued: t.leased_queue.len(),
    }
}

#[derive(Clone)]
pub struct SlotStorageFactory {
    store: SlotStore,
}

impl SlotStorageFactory {
    pub fn new(store: SlotStore) -> Self {
        Self { store }
    }
}

impl StorageFactory for SlotStorageFactory {
    type Storage = SlotStore;

    fn create(
        &self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        Ok(self.store.clone())
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl SlotStore {
    fn mark_piece_completed(&self, pid: u32) {
        let slot_idx = {
            let mut t = self.inner.table.write();
            let mut push_seeding = false;
            let slot_idx = if let Some(entry) = t.active.get_mut(&pid) {
                if entry.phase == SlotPhase::Downloading {
                    if entry.seed_only {
                        entry.phase = SlotPhase::Seeding;
                        push_seeding = true;
                    } else {
                        entry.phase = SlotPhase::Ready;
                    }
                }
                Some(entry.slot_idx)
            } else {
                None
            };
            if push_seeding && !t.seeding_lru.contains(&pid) {
                t.seeding_lru.push_back(pid);
            }
            slot_idx
        };
        if let Some(slot_idx) = slot_idx {
            let actual = self.piece_actual_len(pid).unwrap_or(self.inner.piece_len);
            self.fadvise_dontneed(slot_idx, actual);
            debug!(piece = pid, slot_idx, "piece completed in slot store");
        }
    }
}

impl TorrentStorage for SlotStore {
    fn init(&mut self, _shared: &ManagedTorrentShared, _metadata: &TorrentMetadata) -> Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, mut buf: &mut [u8]) -> Result<()> {
        let base = *self
            .inner
            .file_offsets
            .get(file_id)
            .ok_or_else(|| anyhow!("invalid file_id {file_id}"))?;
        let mut abs = base + offset;
        let plen = self.inner.piece_len;

        while !buf.is_empty() {
            let pid = u32::try_from(abs / plen)?;
            let poff = abs % plen;
            let take = buf.len().min(usize::try_from(plen - poff)?);

            // Lock ordering: acquire per-slot read guard WHILE holding `table.read()` so
            // `scrub_slot` / slot reassignment cannot race `read_exact_at`.
            let (slot_idx, _slot_io_guard) = {
                let t = self.inner.table.read();
                let entry = t
                    .active
                    .get(&pid)
                    .filter(|e| !e.evict_pending)
                    .ok_or_else(|| anyhow!("piece {pid} is not present in slot cache"))?;
                let s = entry.slot_idx;
                let g = self.inner.slot_io_locks[s].read();
                (s, g)
            };

            let disk_off = (slot_idx as u64) * plen + poff;
            self.inner
                .file
                .read_exact_at(&mut buf[..take], disk_off)
                .with_context(|| format!("pread failed piece={pid} slot={slot_idx}"))?;
            abs += take as u64;
            buf = &mut buf[take..];
        }
        Ok(())
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, mut buf: &[u8]) -> Result<()> {
        let base = *self
            .inner
            .file_offsets
            .get(file_id)
            .ok_or_else(|| anyhow!("invalid file_id {file_id}"))?;
        let mut abs = base + offset;
        let plen = self.inner.piece_len;

        while !buf.is_empty() {
            let pid = u32::try_from(abs / plen)?;
            let poff = abs % plen;
            let take = buf.len().min(usize::try_from(plen - poff)?);

            // Lock ordering: check `pid` is actively `Downloading` and acquire per-slot read
            // guard WHILE holding `table.read()`. Late in-flight chunks arriving after a piece
            // was cancelled/evicted/completed are benignly ignored rather than triggering
            // `librqbit`'s fatal `on_fatal_error`, while real OS `pwrite` errors still propagate.
            let slot_guard_opt = {
                let t = self.inner.table.read();
                match t.active.get(&pid) {
                    Some(entry)
                        if !entry.evict_pending && entry.phase == SlotPhase::Downloading =>
                    {
                        let s = entry.slot_idx;
                        Some((s, self.inner.slot_io_locks[s].read()))
                    }
                    _ => None,
                }
            };

            if let Some((slot_idx, _slot_io_guard)) = slot_guard_opt {
                let disk_off = (slot_idx as u64) * plen + poff;
                self.inner
                    .file
                    .write_all_at(&buf[..take], disk_off)
                    .with_context(|| format!("pwrite failed piece={pid} slot={slot_idx}"))?;
            } else {
                debug!(
                    piece = pid,
                    offset = poff,
                    len = take,
                    "ignoring late chunk write for cancelled or non-downloading piece"
                );
            }

            abs += take as u64;
            buf = &buf[take..];
        }
        Ok(())
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> Result<()> {
        Ok(())
    }

    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        // Share the live Arc<SlotStoreInner> across initializing -> paused -> live transitions.
        Ok(Box::new(self.clone()))
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> Result<()> {
        self.mark_piece_completed(piece_index.get());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};
    use tempfile::tempdir;

    fn make_meta(total_files: &[(u64, &str)], piece_len: u64) -> TorrentMeta {
        let total: u64 = total_files.iter().map(|(l, _)| *l).sum();
        let num_pieces = total.div_ceil(piece_len);
        let mut piece_hashes = Vec::with_capacity(num_pieces as usize);
        for i in 0..num_pieces {
            let h: [u8; 20] = Sha1::digest(format!("p{i}").as_bytes()).into();
            piece_hashes.push(h);
        }
        let mut offset = 0u64;
        let mut files = Vec::new();
        for (len, name) in total_files {
            files.push(syphon_common::torrent::TorrentFile {
                rel_path: PathBuf::from(name),
                offset,
                length: *len,
                is_padding: false,
            });
            offset += *len;
        }
        TorrentMeta {
            name: "test".into(),
            is_multi_file: true,
            is_private: false,
            infohash_bytes: [0u8; 20],
            infohash_hex: "00".repeat(20),
            piece_length: piece_len,
            total_size: total,
            piece_hashes,
            files,
        }
    }

    #[test]
    fn slot_reservation_straddling_io_and_deferred_ack() {
        let dir = tempdir().unwrap();
        // 2 files: 100 bytes + 150 bytes = 250 bytes, piece_len = 64 => 4 pieces (64,64,64,58)
        let meta = make_meta(&[(100, "a.bin"), (150, "b.bin")], 64);
        let store =
            SlotStore::new_with_opts(dir.path().join("cache.slots"), 2, &meta, true).unwrap();

        // Lease 3 pieces with only 2 slots -> 2 active, 1 queued
        let (sel, cancelled, _def, counts) = store.apply_lease(&[0, 1, 2], &[], false);
        assert_eq!(sel.len(), 2);
        assert!(sel.contains(&0) && sel.contains(&1));
        assert!(cancelled.is_empty());
        assert_eq!(counts.slots_free, 0);
        assert_eq!(counts.slots_downloading, 2);
        assert_eq!(counts.slots_seeding, 0);
        assert_eq!(counts.lease_queued, 1);

        // Straddling write across piece 0 (offset 60..64) and piece 1 (offset 0..4) inside file 0
        let payload = b"ABCDEFGH";
        store.pwrite_all(0, 60, payload).unwrap();
        let mut read_back = [0u8; 8];
        store.pread_exact(0, 60, &mut read_back).unwrap();
        assert_eq!(&read_back, payload);

        // Mark piece 0 ready and hold an active reader while acking piece 0 with purge=true
        store.mark_piece_completed(0);
        let guard = store.acquire_reader(0).expect("reader acquired");
        let mut tail = [0u8; 4];
        guard.read_at(60, &mut tail).unwrap();
        assert_eq!(&tail, b"ABCD");

        let (evicted, acked, deferred, _sel2, _c2) = store.apply_ack(&[0], true);
        assert!(evicted.is_empty());
        assert_eq!(acked, 0);
        assert_eq!(deferred, 1);

        // Dropping reader stages slot in `pending_scrub_slots` (not free yet until scrubbed!)
        drop(guard);
        let (evicted2, _acked2, deferred2, sel3, c3) = store.apply_ack(&[], false);
        assert_eq!(evicted2, vec![0]);
        assert_eq!(deferred2, 0);
        // Queued piece 2 should now be promoted into the freshly scrubbed slot (reading clean zeroes)!
        assert!(sel3.contains(&1) && sel3.contains(&2));
        assert_eq!(c3.lease_queued, 0);
        assert_eq!(c3.slots_free, 0);
        let mut scrubbed_check = [0xffu8; 4];
        store.pread_exact(1, 28, &mut scrubbed_check).unwrap(); // piece 2 bytes [128..132) -> file 1 offset 28..32
        assert_eq!(scrubbed_check, [0u8; 4]);

        // Lazy-LRU seeding window: mark piece 1 & 2 ready, ack without purge -> stay seeding!
        store.mark_piece_completed(1);
        store.mark_piece_completed(2);
        let (ev3, acked3, _def3, sel4, c4) = store.apply_ack(&[1, 2], false);
        assert!(ev3.is_empty());
        assert_eq!(acked3, 2);
        assert_eq!(c4.slots_seeding, 2);
        assert_eq!(c4.slots_ready, 0);
        assert!(sel4.contains(&1) && sel4.contains(&2));

        // New seed_only lease for piece 3 lazily evicts oldest seeding piece (1), keeping piece 2 seeding!
        let (sel5, evicted5, _def5, c5) = store.apply_lease(&[3], &[], true);
        assert_eq!(evicted5, vec![1]);
        assert!(sel5.contains(&2) && sel5.contains(&3) && !sel5.contains(&1));
        assert_eq!(c5.slots_seeding, 1);
        assert_eq!(c5.slots_downloading, 1);

        // Completing seed_only piece 3 transitions directly to Seeding (not Ready), so purge_seeding clears both 2 & 3!
        store.mark_piece_completed(3);
        let (c_mid, ready_mid) = store.counts_and_ready();
        assert!(ready_mid.is_empty());
        assert_eq!(c_mid.slots_ready, 0);
        assert_eq!(c_mid.slots_seeding, 2);

        let (mut purged, sel6, c6) = store.purge_seeding();
        purged.sort_unstable();
        assert_eq!(purged, vec![2, 3]);
        assert!(sel6.is_empty());
        assert_eq!(c6.slots_seeding, 0);
        assert_eq!(c6.slots_free, 2);
    }

    #[test]
    fn late_pwrite_after_cancel_is_benign_noop_and_evict_pending_revives_on_release() {
        let dir = tempdir().unwrap();
        let meta = make_meta(&[(256, "a.bin")], 64);
        let store =
            SlotStore::new_with_opts(dir.path().join("cache.slots"), 2, &meta, true).unwrap();

        let (sel, _, _, _) = store.apply_lease(&[0, 1], &[], false);
        assert_eq!(sel.len(), 2);

        // Cancel piece 0, then simulate a late in-flight peer chunk arriving for piece 0:
        // must return Ok(()) without corrupting slot or triggering fatal error.
        let (sel_after_cancel, evicted, _, counts) = store.apply_lease(&[], &[0], false);
        assert_eq!(evicted, vec![0]);
        assert!(!sel_after_cancel.contains(&0));
        assert_eq!(counts.slots_free, 1);
        store.pwrite_all(0, 0, &[0xAA; 64]).unwrap();
        assert!(store.pread_exact(0, 0, &mut [0u8; 4]).is_err());

        // Complete piece 1, hold an HTTP reader, cancel piece 1 (evict_pending = true),
        // then re-lease piece 1 while reader is still open -> must revive to Ready!
        store.pwrite_all(0, 64, &[0x55; 64]).unwrap();
        store.mark_piece_completed(1);
        let guard = store.acquire_reader(1).unwrap();

        let (sel_ev_pend, ev_pend, _, _) = store.apply_lease(&[], &[1], false);
        assert!(ev_pend.is_empty());
        assert!(!sel_ev_pend.contains(&1));

        let (sel_revived, _, _, c_revived) = store.apply_lease(&[1], &[], false);
        assert!(sel_revived.contains(&1));
        assert_eq!(c_revived.slots_ready, 1);

        // Dropping reader now must NOT evict the revived piece!
        drop(guard);
        assert!(store.begin_deferred_flush().is_none());
        let mut buf = [0u8; 64];
        store.pread_exact(0, 64, &mut buf).unwrap();
        assert_eq!(buf, [0x55; 64]);

        // Purge with include_active = true clears Ready, Downloading, and queued leases.
        store.apply_lease(&[0, 2, 3], &[], false);
        let (mut purged_all, purged_count, sel_empty, c_empty) = store.purge(true);
        purged_all.sort_unstable();
        assert_eq!(purged_all, vec![0, 1]);
        assert_eq!(purged_count, 4); // 2 active slots + 2 queued leases
        assert!(sel_empty.is_empty());
        assert_eq!(c_empty.slots_free, 2);
        assert_eq!(c_empty.lease_queued, 0);
    }
}
