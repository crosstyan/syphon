use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HaulStateFile {
    pub infohash: String,
    pub verified_pieces: BTreeSet<u32>,
    pub total_bytes_hauled: u64,
}

pub struct StateJournal {
    path: PathBuf,
    state: HaulStateFile,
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
            return Ok(Self { path, state });
        }

        Ok(Self {
            path,
            state: HaulStateFile {
                infohash: expected_infohash.to_string(),
                verified_pieces: BTreeSet::new(),
                total_bytes_hauled: 0,
            },
        })
    }

    pub fn verified_pieces(&self) -> &BTreeSet<u32> {
        &self.state.verified_pieces
    }

    pub fn total_bytes_hauled(&self) -> u64 {
        self.state.total_bytes_hauled
    }

    pub fn record_verified(&mut self, piece: u32, piece_bytes: u64) -> Result<()> {
        if self.state.verified_pieces.insert(piece) {
            self.state.total_bytes_hauled =
                self.state.total_bytes_hauled.saturating_add(piece_bytes);
            self.save()?;
        }
        Ok(())
    }

    pub fn save(&self) -> Result<()> {
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create state dir {}", parent.display()))?;
        }
        let tmp = tmp_path(&self.path);
        let data = serde_json::to_vec_pretty(&self.state)?;
        std::fs::write(&tmp, data)
            .with_context(|| format!("failed to write temp state {}", tmp.display()))?;
        std::fs::rename(&tmp, &self.path).with_context(|| {
            format!(
                "failed to atomically replace state journal {}",
                self.path.display()
            )
        })?;
        Ok(())
    }
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}
