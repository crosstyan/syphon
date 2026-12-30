use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use anyhow::{Context, Result, bail};
use bt_common::torrent::TorrentMeta;
use sha1::{Digest, Sha1};

/// Thread-safe writer that verifies a piece's full SHA-1 in RAM before issuing `pwrite`
/// across the 1..K overlapping destination files.
pub struct DiskWriter {
    meta: Arc<TorrentMeta>,
    dest_root: PathBuf,
    create_missing: bool,
    handles: Vec<OnceLock<File>>,
}

impl DiskWriter {
    pub fn new(meta: Arc<TorrentMeta>, dest_root: PathBuf, create_missing: bool) -> Self {
        let handles = (0..meta.files.len()).map(|_| OnceLock::new()).collect();
        Self {
            meta,
            dest_root,
            create_missing,
            handles,
        }
    }

    /// Verify SHA-1 of `data` against torrent metadata and write verified bytes to disk.
    /// Never writes a single byte if the length or SHA-1 mismatches.
    pub fn verify_and_write_piece(&self, piece: u32, data: &[u8]) -> Result<()> {
        let expected_len = self
            .meta
            .piece_actual_length(piece)
            .with_context(|| format!("piece {piece} out of range"))?;
        if data.len() as u64 != expected_len {
            bail!(
                "piece {piece} length mismatch: got {} bytes, expected {expected_len}",
                data.len()
            );
        }

        let expected_hash = self
            .meta
            .piece_hash(piece)
            .with_context(|| format!("missing expected hash for piece {piece}"))?;
        let actual_hash: [u8; 20] = Sha1::digest(data).into();
        if actual_hash != expected_hash {
            bail!(
                "piece {piece} SHA-1 mismatch: got {} expected {}",
                hex::encode(actual_hash),
                hex::encode(expected_hash)
            );
        }

        let slices = self.meta.piece_file_slices(piece);
        for slice in slices {
            let file = self.open_file(slice.file_idx)?;
            let chunk = &data[slice.piece_offset..slice.piece_offset + slice.len];
            file.write_all_at(chunk, slice.file_offset).with_context(|| {
                format!(
                    "pwrite failed for piece {piece} file_idx={} off={} len={}",
                    slice.file_idx, slice.file_offset, slice.len
                )
            })?;
        }
        Ok(())
    }

    /// Read a piece back from destination files and check its SHA-1.
    pub fn verify_existing_piece(&self, piece: u32) -> Result<bool> {
        let expected_len = self
            .meta
            .piece_actual_length(piece)
            .with_context(|| format!("piece {piece} out of range"))?;
        let expected_hash = self
            .meta
            .piece_hash(piece)
            .with_context(|| format!("missing expected hash for piece {piece}"))?;

        let mut buf = vec![0u8; usize::try_from(expected_len)?];
        for slice in self.meta.piece_file_slices(piece) {
            let path = self.meta.file_disk_path(&self.dest_root, slice.file_idx);
            let Ok(file) = OpenOptions::new().read(true).open(&path) else {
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

    fn open_file(&self, file_idx: usize) -> Result<&File> {
        if let Some(f) = self.handles[file_idx].get() {
            return Ok(f);
        }
        let path = self.meta.file_disk_path(&self.dest_root, file_idx);
        if self.create_missing
            && let Some(parent) = path.parent()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create parent dir {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(self.create_missing)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("failed to open destination file {}", path.display()))?;
        if self.create_missing {
            let expected = self.meta.files[file_idx].length;
            if file.metadata()?.len() < expected {
                file.set_len(expected).with_context(|| {
                    format!(
                        "failed to sparse-extend destination file {} to {expected} bytes",
                        path.display()
                    )
                })?;
            }
        }
        let _ = self.handles[file_idx].set(file);
        Ok(self.handles[file_idx]
            .get()
            .expect("handle was just initialized"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bt_common::torrent::TorrentFile;
    use tempfile::tempdir;

    #[test]
    fn rejects_corrupt_piece_before_writing_and_writes_straddling_valid_piece() {
        let dir = tempdir().unwrap();
        let data = b"0123456789abcdefghijklmno";
        let piece_hashes: Vec<[u8; 20]> = data
            .chunks(8)
            .map(|c| Sha1::digest(c).into())
            .collect();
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
                },
                TorrentFile {
                    rel_path: PathBuf::from("sub/b.bin"),
                    offset: 10,
                    length: 15,
                },
            ],
        });

        let writer = DiskWriter::new(meta.clone(), dir.path().to_path_buf(), true);

        // Corrupt piece 1 must fail WITHOUT creating destination files.
        assert!(writer.verify_and_write_piece(1, b"XXXXXXXX").is_err());
        assert!(!dir.path().join("root/a.bin").exists());

        // Write all valid pieces and verify exact file contents.
        for (idx, chunk) in data.chunks(8).enumerate() {
            writer
                .verify_and_write_piece(idx as u32, chunk)
                .unwrap();
        }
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
                },
                TorrentFile {
                    rel_path: PathBuf::from("pack/x/data/ttdb/vfx/ttdb_vfx.ttpf"),
                    offset: piece_len,
                    length: lazy_len,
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
}
