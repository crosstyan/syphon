use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use bt_common::torrent::TorrentMeta;
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{ManagedTorrentShared, TorrentMetadata};
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;
use tracing::{debug, trace, warn};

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
    active: HashMap<u32, SlotEntry>,
    /// FIFO/LRU ring of already-acked (or seed-only) pieces kept resident in NVMe slots for swarm seeding
    /// until evicted on demand by a new lease or explicit `purge_seeding()`.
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
        let mut t = self.store.inner.table.write();
        let finish_evict = if let Some(entry) = t.active.get_mut(&self.piece) {
            entry.active_readers = entry.active_readers.saturating_sub(1);
            entry.active_readers == 0 && entry.evict_pending
        } else {
            false
        };
        if finish_evict && let Some(entry) = t.active.remove(&self.piece) {
            let slot_idx = entry.slot_idx;
            t.free_slots.push(slot_idx);
            t.deferred_torrent_evicts.push(self.piece);
            drop(t);
            self.store.punch_hole(slot_idx);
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
        if slots_total == 0 {
            bail!("slots_total must be > 0");
        }
        if let Some(parent) = cache_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create cache dir {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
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
            }),
        })
    }

    pub fn cache_path(&self) -> &Path {
        &self.inner.path
    }

    pub fn piece_actual_len(&self, piece: u32) -> Option<u64> {
        if piece >= self.inner.num_pieces {
            return None;
        }
        let start = u64::from(piece) * self.inner.piece_len;
        Some(self.inner.total_size.saturating_sub(start).min(self.inner.piece_len))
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

    /// Update leases: cancel requested pieces, enqueue new pieces, promote waiting pieces into free
    /// (or oldest evictable seeding) slots.
    /// Returns `(selected_pieces_for_torrent, evicted_active_pieces, deferred_evicts, counts)`.
    pub fn apply_lease(
        &self,
        add: &[u32],
        cancel: &[u32],
        seed_only: bool,
    ) -> (HashSet<u32>, Vec<u32>, Vec<u32>, SlotCounts) {
        let mut punched_slots = Vec::new();
        let mut evicted_active = Vec::new();
        let deferred_evicts;
        let selected;
        let counts;

        {
            let mut t = self.inner.table.write();
            deferred_evicts = std::mem::take(&mut t.deferred_torrent_evicts);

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
                        t.free_slots.push(slot_idx);
                        punched_slots.push(slot_idx);
                        evicted_active.push(pid);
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
                    if !entry.evict_pending {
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

            promote_locked(&mut t, &mut punched_slots, &mut evicted_active);
            selected = active_selected_locked(&t);
            counts = counts_locked(&t, self.inner.slots_total);
        }

        for slot_idx in punched_slots {
            self.punch_hole(slot_idx);
        }

        (selected, evicted_active, deferred_evicts, counts)
    }

    /// Acknowledge verified pieces on home.
    /// When `retain_acked && !purge`, completed pieces move to the evictable LRU seeding window
    /// (`SlotPhase::Seeding`) so swarm peers keep downloading from free VPS bandwidth; slots are
    /// reclaimed lazily whenever a queued/new lease needs space.
    /// Returns `(evicted_pieces, acked_count, deferred_count, selected_pieces_for_torrent, counts)`.
    pub fn apply_ack(
        &self,
        pieces: &[u32],
        purge: bool,
    ) -> (Vec<u32>, usize, usize, HashSet<u32>, SlotCounts) {
        let mut punched_slots = Vec::new();
        let mut evicted_pieces = Vec::new();
        let mut acked_count = 0usize;
        let mut deferred = 0usize;
        let selected;
        let counts;

        {
            let mut t = self.inner.table.write();
            evicted_pieces.append(&mut t.deferred_torrent_evicts);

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
                        acked_count += 1;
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
                        t.free_slots.push(slot_idx);
                        punched_slots.push(slot_idx);
                        evicted_pieces.push(pid);
                        acked_count += 1;
                    }
                }
            }

            promote_locked(&mut t, &mut punched_slots, &mut evicted_pieces);
            selected = active_selected_locked(&t);
            counts = counts_locked(&t, self.inner.slots_total);
        }

        for slot_idx in punched_slots {
            self.punch_hole(slot_idx);
        }

        (evicted_pieces, acked_count, deferred, selected, counts)
    }

    /// Explicitly evict and hole-punch all `Seeding` slots to reclaim disk space on demand.
    pub fn purge_seeding(&self) -> (Vec<u32>, HashSet<u32>, SlotCounts) {
        let mut punched_slots = Vec::new();
        let mut evicted_pieces = Vec::new();
        let selected;
        let counts;

        {
            let mut t = self.inner.table.write();
            evicted_pieces.append(&mut t.deferred_torrent_evicts);

            let seeding_pids: Vec<u32> = t
                .active
                .iter()
                .filter(|(_, e)| e.phase == SlotPhase::Seeding && !e.evict_pending)
                .map(|(&pid, _)| pid)
                .collect();

            t.seeding_lru.clear();
            for pid in seeding_pids {
                if let Some(entry) = t.active.get_mut(&pid) {
                    if entry.active_readers > 0 {
                        entry.evict_pending = true;
                    } else {
                        let slot_idx = entry.slot_idx;
                        t.active.remove(&pid);
                        t.free_slots.push(slot_idx);
                        punched_slots.push(slot_idx);
                        evicted_pieces.push(pid);
                    }
                }
            }

            promote_locked(&mut t, &mut punched_slots, &mut evicted_pieces);
            selected = active_selected_locked(&t);
            counts = counts_locked(&t, self.inner.slots_total);
        }

        for slot_idx in punched_slots {
            self.punch_hole(slot_idx);
        }

        (evicted_pieces, selected, counts)
    }

    pub fn take_deferred_evicts(&self) -> Vec<u32> {
        let mut t = self.inner.table.write();
        std::mem::take(&mut t.deferred_torrent_evicts)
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

    fn slot_of(&self, piece: u32) -> Option<usize> {
        let t = self.inner.table.read();
        t.active
            .get(&piece)
            .filter(|e| !e.evict_pending)
            .map(|e| e.slot_idx)
    }

    fn punch_hole(&self, slot_idx: usize) {
        let off = (slot_idx as u64 * self.inner.piece_len) as libc::off_t;
        let len = self.inner.piece_len as libc::off_t;
        let fd = self.inner.file.as_raw_fd();
        // SAFETY: valid file descriptor, byte-aligned offset & length within file bounds.
        let rc = unsafe {
            libc::fallocate(
                fd,
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                off,
                len,
            )
        };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            let raw = err.raw_os_error().unwrap_or_default();
            if raw != libc::EOPNOTSUPP && raw != libc::ENOSYS {
                warn!(slot_idx, %err, "fallocate PUNCH_HOLE failed");
            }
        }
    }

    fn fadvise_dontneed(&self, slot_idx: usize, len: u64) {
        let off = (slot_idx as u64 * self.inner.piece_len) as libc::off_t;
        let fd = self.inner.file.as_raw_fd();
        // SAFETY: valid file descriptor and advisory page-cache hint.
        let rc = unsafe { libc::posix_fadvise(fd, off, len as libc::off_t, libc::POSIX_FADV_DONTNEED) };
        if rc != 0 {
            trace!(slot_idx, rc, "posix_fadvise POSIX_FADV_DONTNEED returned non-zero");
        }
    }
}

fn pop_evictable_seeding_slot_locked(
    t: &mut SlotTable,
    punched_slots: &mut Vec<usize>,
    evicted_pieces: &mut Vec<u32>,
) -> Option<usize> {
    let mut skipped = Vec::new();
    let mut chosen = None;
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
            punched_slots.push(removed.slot_idx);
            evicted_pieces.push(old_pid);
            chosen = Some(removed.slot_idx);
            break;
        }
    }
    for pid in skipped.into_iter().rev() {
        t.seeding_lru.push_front(pid);
    }
    chosen
}

fn promote_locked(
    t: &mut SlotTable,
    punched_slots: &mut Vec<usize>,
    evicted_pieces: &mut Vec<u32>,
) {
    while let Some(pid) = t.leased_queue.front().copied() {
        let slot_idx = if let Some(s) = t.free_slots.pop() {
            s
        } else if let Some(s) = pop_evictable_seeding_slot_locked(t, punched_slots, evicted_pieces)
        {
            s
        } else {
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
            let slot_idx = self
                .slot_of(pid)
                .ok_or_else(|| anyhow!("piece {pid} is not present in slot cache"))?;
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
            let slot_idx = self
                .slot_of(pid)
                .ok_or_else(|| anyhow!("piece {pid} has no reserved slot for write"))?;
            let disk_off = (slot_idx as u64) * plen + poff;
            self.inner
                .file
                .write_all_at(&buf[..take], disk_off)
                .with_context(|| format!("pwrite failed piece={pid} slot={slot_idx}"))?;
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
            files.push(bt_common::torrent::TorrentFile {
                rel_path: PathBuf::from(name),
                offset,
                length: *len,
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
        let store = SlotStore::new_with_opts(dir.path().join("cache.slots"), 2, &meta, true).unwrap();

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

        // Dropping reader completes eviction and returns slot to free list
        drop(guard);
        let (evicted2, _acked2, deferred2, sel3, c3) = store.apply_ack(&[], false);
        assert_eq!(evicted2, vec![0]);
        assert_eq!(deferred2, 0);
        // Queued piece 2 should now be promoted into the freed slot!
        assert!(sel3.contains(&1) && sel3.contains(&2));
        assert_eq!(c3.lease_queued, 0);
        assert_eq!(c3.slots_free, 0);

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
}
