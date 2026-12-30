use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use sha1::{Digest, Sha1};
use syphon_common::torrent::{TorrentFile, TorrentMeta};

use crate::error::HaulError;

pub const DEFAULT_MAX_OPEN_FILES: usize = 128;
const INIT_LOCK_STRIPES: usize = 64;

struct CachedFile {
    file: Arc<File>,
    writable: bool,
}

#[derive(Default)]
struct FdCache {
    entries: HashMap<usize, CachedFile>,
    lru: VecDeque<usize>,
    /// Files modified via `pwrite` since the last `sync_dirty()` durability barrier.
    dirty: HashMap<usize, Arc<File>>,
}

impl FdCache {
    fn touch_lru(&mut self, file_idx: usize) {
        if self.lru.back() == Some(&file_idx) {
            return;
        }
        self.lru.retain(|&idx| idx != file_idx);
        self.lru.push_back(file_idx);
    }

    fn get(&mut self, file_idx: usize, need_write: bool) -> Option<Arc<File>> {
        let ok = self
            .entries
            .get(&file_idx)
            .is_some_and(|e| !need_write || e.writable);
        if !ok {
            return None;
        }
        self.touch_lru(file_idx);
        let file = self.entries[&file_idx].file.clone();
        if need_write {
            self.dirty.entry(file_idx).or_insert_with(|| file.clone());
        }
        Some(file)
    }

    /// Insert an opened file into the bounded LRU cache, returning any evicted dirty file handle
    /// that must be `sync_data()`'d outside the lock if `dirty` would otherwise exceed capacity.
    fn insert(
        &mut self,
        file_idx: usize,
        file: Arc<File>,
        writable: bool,
        mark_dirty: bool,
        max_open: usize,
    ) -> Vec<Arc<File>> {
        let cap = max_open.max(1);
        let mut to_sync_now = Vec::new();

        self.entries.insert(
            file_idx,
            CachedFile {
                file: file.clone(),
                writable,
            },
        );
        self.touch_lru(file_idx);
        if mark_dirty {
            self.dirty.insert(file_idx, file);
        }

        while self.entries.len() > cap {
            let Some(victim_idx) = self.lru.pop_front() else {
                break;
            };
            if victim_idx == file_idx && self.entries.len() == 1 {
                self.lru.push_back(victim_idx);
                break;
            }
            self.entries.remove(&victim_idx);
            // Keep total live file descriptors (entries union dirty) strictly bounded by `cap`
            // by flushing evicted dirty descriptors immediately when `dirty` holds unique handles.
            if self.entries.len() + self.dirty.len() > cap
                && let Some(dirty_file) = self.dirty.remove(&victim_idx)
            {
                to_sync_now.push(dirty_file);
            }
        }

        to_sync_now
    }

    fn take_dirty(&mut self) -> Vec<(usize, Arc<File>)> {
        self.dirty.drain().collect()
    }

    fn restore_dirty(&mut self, items: Vec<(usize, Arc<File>)>) {
        for (idx, f) in items {
            self.dirty.entry(idx).or_insert(f);
        }
    }
}

/// Thread-safe writer that verifies a piece's full SHA-1 in RAM before issuing `pwrite`
/// across the 1..K overlapping destination files, backed by a bounded LRU file-descriptor cache.
pub struct DiskWriter {
    meta: Arc<TorrentMeta>,
    dest_root: PathBuf,
    create_missing: bool,
    max_open_files: usize,
    cache: Mutex<FdCache>,
    init_locks: Vec<Mutex<()>>,
    empty_files_ready: AtomicBool,
    empty_files_mu: Mutex<()>,
}

impl DiskWriter {
    pub fn new(meta: Arc<TorrentMeta>, dest_root: PathBuf, create_missing: bool) -> Self {
        Self::with_max_open_files(meta, dest_root, create_missing, DEFAULT_MAX_OPEN_FILES)
    }

    pub fn with_max_open_files(
        meta: Arc<TorrentMeta>,
        dest_root: PathBuf,
        create_missing: bool,
        max_open_files: usize,
    ) -> Self {
        let init_locks = (0..INIT_LOCK_STRIPES).map(|_| Mutex::new(())).collect();
        Self {
            meta,
            dest_root,
            create_missing,
            max_open_files: max_open_files.max(1),
            cache: Mutex::new(FdCache::default()),
            init_locks,
            empty_files_ready: AtomicBool::new(false),
            empty_files_mu: Mutex::new(()),
        }
    }

    pub fn dest_root(&self) -> &PathBuf {
        &self.dest_root
    }

    pub fn open_fd_count(&self) -> usize {
        let c = self.cache.lock();
        let mut indices: std::collections::HashSet<usize> = c.entries.keys().copied().collect();
        indices.extend(c.dirty.keys().copied());
        indices.len()
    }

    /// Verify SHA-1 of `data` against torrent metadata and write verified bytes to disk.
    /// Never creates or writes a single byte if the length or SHA-1 mismatches.
    pub fn verify_and_write_piece(&self, piece: u32, data: &[u8]) -> Result<(), HaulError> {
        let expected_len = self.meta.piece_actual_length(piece).ok_or_else(|| {
            HaulError::local_msg(Some(piece), format!("piece {piece} out of range"))
        })?;
        if data.len() as u64 != expected_len {
            return Err(HaulError::Sha1Mismatch {
                piece,
                expected: format!("{expected_len} bytes"),
                actual: format!("{} bytes", data.len()),
            });
        }

        let expected_hash = self.meta.piece_hash(piece).ok_or_else(|| {
            HaulError::local_msg(
                Some(piece),
                format!("missing expected hash for piece {piece}"),
            )
        })?;
        let actual_hash: [u8; 20] = Sha1::digest(data).into();
        if actual_hash != expected_hash {
            return Err(HaulError::Sha1Mismatch {
                piece,
                expected: hex::encode(expected_hash),
                actual: hex::encode(actual_hash),
            });
        }

        self.ensure_empty_files_materialized()?;

        let slices = self.meta.piece_file_slices(piece);
        for slice in slices {
            let file = self.acquire_file(slice.file_idx, true, Some(piece))?;
            let chunk = &data[slice.piece_offset..slice.piece_offset + slice.len];
            file.write_all_at(chunk, slice.file_offset).map_err(|e| {
                HaulError::local_io(
                    Some(piece),
                    format!(
                        "pwrite failed for piece {piece} file_idx={} off={} len={}",
                        slice.file_idx, slice.file_offset, slice.len
                    ),
                    e,
                )
            })?;
        }
        Ok(())
    }

    /// Materialize any legitimate 0-byte files (`length == 0`, skipping BEP-47 `.pad/` padding
    /// files) when `create_missing` is enabled. Idempotent after first successful pass.
    pub fn materialize_empty_files(&self) -> Result<usize, HaulError> {
        if !self.create_missing {
            return Ok(0);
        }
        let _guard = self.empty_files_mu.lock();
        let mut created = 0usize;
        for (file_idx, entry) in self.meta.files.iter().enumerate() {
            if entry.length != 0 || is_padding_file(entry) {
                continue;
            }
            let path = self.meta.file_disk_path(&self.dest_root, file_idx);
            if path.exists() {
                continue;
            }
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    HaulError::local_io(
                        None,
                        format!("failed to create parent dir {}", parent.display()),
                        e,
                    )
                })?;
            }
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
                .map_err(|e| {
                    HaulError::local_io(
                        None,
                        format!("failed to create 0-byte file {}", path.display()),
                        e,
                    )
                })?;
            f.sync_data().map_err(|e| {
                HaulError::local_io(
                    None,
                    format!("failed to sync 0-byte file {}", path.display()),
                    e,
                )
            })?;
            created += 1;
        }
        self.empty_files_ready.store(true, Ordering::Release);
        Ok(created)
    }

    fn ensure_empty_files_materialized(&self) -> Result<(), HaulError> {
        if !self.create_missing || self.empty_files_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        self.materialize_empty_files().map(|_| ())
    }

    /// `fdatasync` all destination file handles modified since the last `sync_dirty()` call.
    pub fn sync_dirty(&self) -> Result<usize, HaulError> {
        let dirty = self.cache.lock().take_dirty();
        let total = dirty.len();
        let mut iter = dirty.into_iter();
        while let Some((file_idx, file)) = iter.next() {
            if let Err(e) = file.sync_data() {
                let mut restore = vec![(file_idx, file)];
                restore.extend(iter);
                self.cache.lock().restore_dirty(restore);
                let path = self.meta.file_disk_path(&self.dest_root, file_idx);
                return Err(HaulError::local_io(
                    None,
                    format!("fdatasync failed for {}", path.display()),
                    e,
                ));
            }
        }
        Ok(total)
    }

    /// Read a piece back from destination files (reusing the bounded LRU FD cache) and check its SHA-1.
    pub fn verify_existing_piece(&self, piece: u32) -> Result<bool, HaulError> {
        let expected_len = self.meta.piece_actual_length(piece).ok_or_else(|| {
            HaulError::local_msg(Some(piece), format!("piece {piece} out of range"))
        })?;
        let expected_hash = self.meta.piece_hash(piece).ok_or_else(|| {
            HaulError::local_msg(
                Some(piece),
                format!("missing expected hash for piece {piece}"),
            )
        })?;
        let len_usize = usize::try_from(expected_len).map_err(|_| {
            HaulError::local_msg(
                Some(piece),
                format!("piece {piece} length {expected_len} overflows usize"),
            )
        })?;

        let mut buf = vec![0u8; len_usize];
        for slice in self.meta.piece_file_slices(piece) {
            let Ok(file) = self.acquire_file(slice.file_idx, false, Some(piece)) else {
                return Ok(false);
            };
            let target = &mut buf[slice.piece_offset..slice.piece_offset + slice.len];
            if file.read_exact_at(target, slice.file_offset).is_err() {
                return Ok(false);
            }
        }
        let actual: [u8; 20] = Sha1::digest(&buf).into();
        Ok(actual == expected_hash)
    }

    fn acquire_file(
        &self,
        file_idx: usize,
        for_write: bool,
        piece_ctx: Option<u32>,
    ) -> Result<Arc<File>, HaulError> {
        if let Some(f) = self.cache.lock().get(file_idx, for_write) {
            return Ok(f);
        }

        // Serialize initialization per stripe so concurrent workers never race `open` + `set_len`
        // on the same destination file, while keeping all I/O outside the global LRU mutex.
        let _stripe = self.init_locks[file_idx % INIT_LOCK_STRIPES].lock();
        if let Some(f) = self.cache.lock().get(file_idx, for_write) {
            return Ok(f);
        }

        let path = self.meta.file_disk_path(&self.dest_root, file_idx);
        if for_write
            && self.create_missing
            && let Some(parent) = path.parent()
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                HaulError::local_io(
                    piece_ctx,
                    format!("failed to create parent dir {}", parent.display()),
                    e,
                )
            })?;
        }

        let writable = for_write;
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .create(for_write && self.create_missing)
            .truncate(false)
            .open(&path)
            .map_err(|e| {
                HaulError::local_io(
                    piece_ctx,
                    format!("failed to open destination file {}", path.display()),
                    e,
                )
            })?;

        if for_write && self.create_missing {
            let expected = self.meta.files[file_idx].length;
            let current_len = file
                .metadata()
                .map_err(|e| {
                    HaulError::local_io(
                        piece_ctx,
                        format!("failed to stat destination file {}", path.display()),
                        e,
                    )
                })?
                .len();
            if current_len < expected {
                file.set_len(expected).map_err(|e| {
                    HaulError::local_io(
                        piece_ctx,
                        format!(
                            "failed to sparse-extend destination file {} to {expected} bytes",
                            path.display()
                        ),
                        e,
                    )
                })?;
            }
        }

        let arc_file = Arc::new(file);
        let evicted_dirty = self.cache.lock().insert(
            file_idx,
            arc_file.clone(),
            writable,
            for_write,
            self.max_open_files,
        );
        drop(_stripe);

        for dirty_file in evicted_dirty {
            dirty_file.sync_data().map_err(|e| {
                HaulError::local_io(
                    piece_ctx,
                    "fdatasync failed while evicting dirty LRU file handle",
                    e,
                )
            })?;
        }

        Ok(arc_file)
    }
}

/// Detect BEP-47 `attr="p"` / `.pad/` or legacy BitComet `._____padding_file_*` padding entries
/// so we never materialize bogus padding files on disk.
pub fn is_padding_file(entry: &TorrentFile) -> bool {
    if entry.is_padding {
        return true;
    }
    let mut components = entry.rel_path.components().peekable();
    if let Some(first) = components.peek()
        && first.as_os_str() == ".pad"
    {
        return true;
    }
    entry
        .rel_path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|name| name.starts_with("._____padding_file_"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn rejects_corrupt_piece_before_writing_and_writes_straddling_valid_piece() {
        let dir = tempdir().unwrap();
        let data = b"0123456789abcdefghijklmno";
        let piece_hashes: Vec<[u8; 20]> = data.chunks(8).map(|c| Sha1::digest(c).into()).collect();
        let meta = Arc::new(TorrentMeta {
            name: "root".into(),
            is_multi_file: true,
            is_private: false,
            infohash_bytes: [0u8; 20],
            infohash_hex: "00".repeat(20),
            piece_length: 8,
            total_size: 25,
            piece_hashes,
            files: vec![
                TorrentFile {
                    rel_path: PathBuf::from("a.bin"),
                    offset: 0,
                    length: 10,
                    is_padding: false,
                },
                TorrentFile {
                    rel_path: PathBuf::from("sub/b.bin"),
                    offset: 10,
                    length: 15,
                    is_padding: false,
                },
            ],
        });

        let writer = DiskWriter::new(meta, dir.path().to_path_buf(), true);

        // Corrupt piece 1 must fail with Sha1Mismatch WITHOUT creating destination files.
        let err = writer.verify_and_write_piece(1, b"XXXXXXXX").unwrap_err();
        assert!(matches!(err, HaulError::Sha1Mismatch { piece: 1, .. }));
        assert!(!dir.path().join("root/a.bin").exists());

        // Write all valid pieces, sync dirty handles, and verify exact file contents.
        for (idx, chunk) in data.chunks(8).enumerate() {
            writer.verify_and_write_piece(idx as u32, chunk).unwrap();
        }
        assert_eq!(writer.sync_dirty().unwrap(), 2);
        assert_eq!(
            std::fs::read(dir.path().join("root/a.bin")).unwrap(),
            b"0123456789"
        );
        assert_eq!(
            std::fs::read(dir.path().join("root/sub/b.bin")).unwrap(),
            b"abcdefghijklmno"
        );
        for i in 0..4 {
            assert!(writer.verify_existing_piece(i).unwrap());
        }
    }

    #[test]
    fn creates_missing_nested_files_sparsely_to_full_torrent_length() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempdir().unwrap();
        let piece_len = 8u64;
        let lazy_len = 1_048_576u64; // 1 MiB sparse file
        let total = piece_len + lazy_len;
        let num_pieces = total.div_ceil(piece_len) as usize;
        let p0 = b"01234567";
        let p1 = b"ABCDEFGH";
        let mut piece_hashes = vec![[0u8; 20]; num_pieces];
        piece_hashes[0] = Sha1::digest(p0).into();
        piece_hashes[1] = Sha1::digest(p1).into();

        let meta = Arc::new(TorrentMeta {
            name: "root".into(),
            is_multi_file: true,
            is_private: false,
            infohash_bytes: [0u8; 20],
            infohash_hex: "00".repeat(20),
            piece_length: piece_len,
            total_size: total,
            piece_hashes,
            files: vec![
                TorrentFile {
                    rel_path: PathBuf::from("existing.bin"),
                    offset: 0,
                    length: piece_len,
                    is_padding: false,
                },
                TorrentFile {
                    rel_path: PathBuf::from("pack/x/data/ttdb/vfx/ttdb_vfx.ttpf"),
                    offset: piece_len,
                    length: lazy_len,
                    is_padding: false,
                },
            ],
        });

        // Pre-create file 0 only; leave nested file 1 completely absent (qB lazy creation).
        std::fs::create_dir_all(dir.path().join("root")).unwrap();
        std::fs::write(dir.path().join("root/existing.bin"), p0).unwrap();

        let writer = DiskWriter::new(meta, dir.path().to_path_buf(), true);
        writer.verify_and_write_piece(1, p1).unwrap();

        let created_path = dir.path().join("root/pack/x/data/ttdb/vfx/ttdb_vfx.ttpf");
        let md = std::fs::metadata(&created_path).unwrap();
        assert_eq!(md.len(), lazy_len);
        assert!(
            md.blocks() * 512 < 131_072,
            "expected sparse allocation, got {} allocated bytes",
            md.blocks() * 512
        );
        assert!(writer.verify_existing_piece(1).unwrap());
    }

    #[test]
    fn materializes_legitimate_zero_byte_files_skipping_pad_and_caps_lru_fds() {
        let dir = tempdir().unwrap();
        let num_real_files = 12usize;
        let mut concat = Vec::new();
        let mut files = vec![
            TorrentFile {
                rel_path: PathBuf::from("empty/README.empty"),
                offset: 0,
                length: 0,
                is_padding: false,
            },
            TorrentFile {
                rel_path: PathBuf::from(".pad/0"),
                offset: 0,
                length: 0,
                is_padding: true,
            },
            TorrentFile {
                rel_path: PathBuf::from("bep47/attr_p_align"),
                offset: 0,
                length: 0,
                is_padding: true,
            },
            TorrentFile {
                rel_path: PathBuf::from("._____padding_file_0"),
                offset: 0,
                length: 0,
                is_padding: false,
            },
        ];

        for i in 0..num_real_files {
            let chunk = format!("FILE-{i:02}!");
            assert_eq!(chunk.len(), 8);
            files.push(TorrentFile {
                rel_path: PathBuf::from(format!("shards/f{i:02}.bin")),
                offset: concat.len() as u64,
                length: 8,
                is_padding: false,
            });
            concat.extend_from_slice(chunk.as_bytes());
        }
        files.push(TorrentFile {
            rel_path: PathBuf::from("tail/marker.keep"),
            offset: concat.len() as u64,
            length: 0,
            is_padding: false,
        });

        let piece_hashes: Vec<[u8; 20]> =
            concat.chunks(8).map(|c| Sha1::digest(c).into()).collect();
        let meta = Arc::new(TorrentMeta {
            name: "pack".into(),
            is_multi_file: true,
            is_private: false,
            infohash_bytes: [0u8; 20],
            infohash_hex: "11".repeat(20),
            piece_length: 8,
            total_size: concat.len() as u64,
            piece_hashes,
            files,
        });

        // Cap LRU cache to 3 open files across 12 real files.
        let writer = DiskWriter::with_max_open_files(meta, dir.path().to_path_buf(), true, 3);
        for (idx, chunk) in concat.chunks(8).enumerate() {
            writer.verify_and_write_piece(idx as u32, chunk).unwrap();
            assert!(
                writer.open_fd_count() <= 3,
                "LRU FD cache exceeded cap: {}",
                writer.open_fd_count()
            );
        }
        writer.sync_dirty().unwrap();

        // Legitimate 0-byte files must exist with len 0; .pad/ & legacy padding must NOT exist.
        assert_eq!(
            std::fs::metadata(dir.path().join("pack/empty/README.empty"))
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            std::fs::metadata(dir.path().join("pack/tail/marker.keep"))
                .unwrap()
                .len(),
            0
        );
        assert!(!dir.path().join("pack/.pad").exists());
        assert!(!dir.path().join("pack/bep47").exists());
        assert!(!dir.path().join("pack/._____padding_file_0").exists());

        for idx in 0..num_real_files {
            assert!(writer.verify_existing_piece(idx as u32).unwrap());
            assert!(writer.open_fd_count() <= 3);
        }
    }
}
