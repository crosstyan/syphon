use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::error::HaulError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HaulStateFile {
    pub infohash: String,
    pub verified_pieces: BTreeSet<u32>,
    pub total_bytes_hauled: u64,
}

pub struct StateJournal {
    path: PathBuf,
    state: HaulStateFile,
    generation: u64,
    flushed_generation: u64,
    dirty_pieces: usize,
}

impl StateJournal {
    pub fn load_or_create(path: PathBuf, expected_infohash: &str) -> Result<Self> {
        if path.exists() {
            let raw = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read state journal {}", path.display()))?;
            let state: HaulStateFile = serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse state journal {}", path.display()))?;
            if state.infohash != expected_infohash {
                bail!(
                    "state journal {} is for infohash {} (expected {})",
                    path.display(),
                    state.infohash,
                    expected_infohash
                );
            }
            return Ok(Self {
                path,
                state,
                generation: 0,
                flushed_generation: 0,
                dirty_pieces: 0,
            });
        }

        Ok(Self {
            path,
            state: HaulStateFile {
                infohash: expected_infohash.to_string(),
                verified_pieces: BTreeSet::new(),
                total_bytes_hauled: 0,
            },
            generation: 0,
            flushed_generation: 0,
            dirty_pieces: 0,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn verified_pieces(&self) -> &BTreeSet<u32> {
        &self.state.verified_pieces
    }

    pub fn total_bytes_hauled(&self) -> u64 {
        self.state.total_bytes_hauled
    }

    pub fn is_dirty(&self) -> bool {
        self.generation > self.flushed_generation
    }

    pub fn dirty_pieces(&self) -> usize {
        self.dirty_pieces
    }

    /// Record a verified piece in memory without blocking on disk I/O (call `snapshot_for_flush` +
    /// `write_durable` + `mark_flushed` from a background blocking task to commit durably).
    pub fn record_verified_in_memory(&mut self, piece: u32, piece_bytes: u64) -> bool {
        if self.state.verified_pieces.insert(piece) {
            self.state.total_bytes_hauled =
                self.state.total_bytes_hauled.saturating_add(piece_bytes);
            self.generation = self.generation.saturating_add(1);
            self.dirty_pieces = self.dirty_pieces.saturating_add(1);
            return true;
        }
        false
    }

    /// Take a point-in-time snapshot if there are un-flushed changes.
    pub fn snapshot_for_flush(&self) -> Option<(u64, PathBuf, HaulStateFile)> {
        if !self.is_dirty() {
            return None;
        }
        Some((self.generation, self.path.clone(), self.state.clone()))
    }

    /// Mark changes up through `flushed_gen` as durably persisted on disk.
    pub fn mark_flushed(&mut self, flushed_gen: u64) {
        if flushed_gen > self.flushed_generation {
            self.flushed_generation = flushed_gen;
            if self.flushed_generation >= self.generation {
                self.dirty_pieces = 0;
            }
        }
    }

    /// Record a verified piece and immediately flush durably to disk.
    pub fn record_verified(&mut self, piece: u32, piece_bytes: u64) -> Result<(), HaulError> {
        if self.record_verified_in_memory(piece, piece_bytes) {
            let cur_gen = self.generation;
            self.save()?;
            self.mark_flushed(cur_gen);
        }
        Ok(())
    }

    pub fn save(&self) -> Result<(), HaulError> {
        Self::write_durable(&self.path, &self.state)
    }

    /// Atomically persist `state` to `path` via temp-file `write_all` + `File::sync_all` + `rename`
    /// + parent directory `sync_all`.
    pub fn write_durable(path: &Path, state: &HaulStateFile) -> Result<(), HaulError> {
        let parent_dir = path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(parent) = parent_dir {
            std::fs::create_dir_all(parent).map_err(|e| {
                HaulError::local_io(
                    None,
                    format!("failed to create state dir {}", parent.display()),
                    e,
                )
            })?;
        }

        let tmp = tmp_path(path);
        let data = serde_json::to_vec(state).map_err(|e| {
            HaulError::local_msg(
                None,
                format!("failed to serialize state journal {}: {e}", path.display()),
            )
        })?;

        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp)
                .map_err(|e| {
                    HaulError::local_io(
                        None,
                        format!("failed to create temp state {}", tmp.display()),
                        e,
                    )
                })?;
            file.write_all(&data).map_err(|e| {
                HaulError::local_io(
                    None,
                    format!("failed to write temp state {}", tmp.display()),
                    e,
                )
            })?;
            file.sync_all().map_err(|e| {
                HaulError::local_io(
                    None,
                    format!("failed to fsync temp state {}", tmp.display()),
                    e,
                )
            })?;
        }

        std::fs::rename(&tmp, path).map_err(|e| {
            HaulError::local_io(
                None,
                format!(
                    "failed to atomically replace state journal {}",
                    path.display()
                ),
                e,
            )
        })?;

        sync_parent_dir(path)?;
        Ok(())
    }
}

fn sync_parent_dir(path: &Path) -> Result<(), HaulError> {
    let dir_path = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    match File::open(dir_path) {
        Ok(dir) => match dir.sync_all() {
            Ok(()) => Ok(()),
            // Some virtual/network filesystems reject fsync on directories with EINVAL/EBADF/EROFS.
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(22 /* EINVAL */ | 9 /* EBADF */ | 30 /* EROFS */)
                ) =>
            {
                Ok(())
            }
            Err(e) => Err(HaulError::local_io(
                None,
                format!("failed to fsync state parent dir {}", dir_path.display()),
                e,
            )),
        },
        Err(e) => Err(HaulError::local_io(
            None,
            format!("failed to open state parent dir {}", dir_path.display()),
            e,
        )),
    }
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn batched_snapshot_roundtrips_and_tracks_generations() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sub/state.json");
        let hash = "aa".repeat(20);
        let mut j = StateJournal::load_or_create(path.clone(), &hash).unwrap();
        assert!(!j.is_dirty());
        assert!(j.snapshot_for_flush().is_none());

        assert!(j.record_verified_in_memory(3, 1024));
        assert!(j.record_verified_in_memory(1, 2048));
        assert!(!j.record_verified_in_memory(3, 1024)); // duplicate ignored
        assert_eq!(j.dirty_pieces(), 2);

        let (gen1, snap_path, snap) = j.snapshot_for_flush().unwrap();
        StateJournal::write_durable(&snap_path, &snap).unwrap();

        // Simulate another piece arriving while disk flush was in-flight:
        assert!(j.record_verified_in_memory(7, 512));
        j.mark_flushed(gen1);
        assert!(j.is_dirty(), "generation 3 should still be marked dirty");

        let (gen2, snap_path2, snap2) = j.snapshot_for_flush().unwrap();
        StateJournal::write_durable(&snap_path2, &snap2).unwrap();
        j.mark_flushed(gen2);
        assert!(!j.is_dirty());
        assert_eq!(j.dirty_pieces(), 0);

        let reloaded = StateJournal::load_or_create(path, &hash).unwrap();
        assert_eq!(
            reloaded
                .verified_pieces()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![1, 3, 7]
        );
        assert_eq!(reloaded.total_bytes_hauled(), 3584);
    }
}
