use std::{collections::HashSet, sync::Arc};

use crate::{
    chunk_tracker::{ChunkTracker, HaveNeededSelected},
    type_aliases::FileStorage,
};

use super::{ManagedTorrentShared, TorrentMetadata, streaming::TorrentStreams};

pub struct TorrentStatePaused {
    pub(crate) shared: Arc<ManagedTorrentShared>,
    pub(crate) metadata: Arc<TorrentMetadata>,
    pub(crate) files: FileStorage,
    pub(crate) chunk_tracker: ChunkTracker,
    pub(crate) streams: Arc<TorrentStreams>,
}

impl TorrentStatePaused {
    pub(crate) fn update_only_files(&mut self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        self.chunk_tracker
            .update_only_files(&self.metadata.file_infos, only_files)?;
        Ok(())
    }

    pub(crate) fn update_selected_pieces(&mut self, pieces: &HashSet<u32>) -> anyhow::Result<()> {
        self.chunk_tracker.update_selected_pieces(pieces, |_| false);
        Ok(())
    }

    pub(crate) fn evict_pieces(&mut self, pieces: &[u32]) -> usize {
        let mut evicted = 0usize;
        for &pid in pieces {
            if let Some(valid) = self.chunk_tracker.get_lengths().validate_piece_index(pid)
                && self.chunk_tracker.evict_piece(valid) > 0
            {
                evicted += 1;
            }
        }
        self.chunk_tracker.finish_evict(&self.metadata.file_infos);
        evicted
    }

    pub(crate) fn hns(&self) -> &HaveNeededSelected {
        self.chunk_tracker.get_hns()
    }
}
