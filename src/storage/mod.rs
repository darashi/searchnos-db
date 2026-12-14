use std::error::Error;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use crate::nostr::Filter;

mod batched_query;
mod compaction;
mod event;
mod hot;
mod partition;
mod query;
mod recovery;
mod reindex;
mod reindex_runner;
mod search;
mod sidecar_queue;
mod text;
mod visibility;
use event::EventPacket;
pub(crate) use event::LiveEvent;
use hot::{HotEvents, HotState};

const SECONDS_PER_DAY: u64 = 24 * 60 * 60;
const IO_BUFFER_BYTES: usize = 64 * 1024;

const FIELD_SEPARATOR: &str = "\u{1f}";
const SEARCH_INDEX_MAGIC: &[u8; 8] = b"SRCHSI01";
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

pub const DEFAULT_HOT_MAX_BYTES: u64 = 1024 * 1024;

pub struct Storage {
    hot_events: HotEvents,
}

impl Storage {
    pub(crate) fn append_note<'a>(
        &self,
        note: ndb::NdbNote<'a>,
    ) -> Result<LiveEvent<'a>, Box<dyn Error>> {
        self.hot_events.append_note(note)
    }

    #[cfg(test)]
    fn append_packet<'a>(&self, data: &'a [u8]) -> Result<LiveEvent<'a>, Box<dyn Error>> {
        self.append_note(ndb::NdbNote::from_bytes(data)?)
    }

    pub fn compact(&self) -> Result<CompactStats, Box<dyn Error>> {
        self.hot_events.compact()
    }

    #[cfg(test)]
    pub fn query(&self, filters: &[Filter]) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
        let mut packets = Vec::new();
        self.query_streaming(filters, |packet| {
            packets.push(packet);
            Ok(())
        })?;
        Ok(packets)
    }

    pub fn query_streaming(
        &self,
        filters: &[Filter],
        mut emit: impl FnMut(Vec<u8>) -> Result<(), Box<dyn Error>>,
    ) -> Result<(), Box<dyn Error>> {
        self.hot_events.query_streaming_batch(
            &[filters],
            |_| true,
            |packet, _| {
                emit(packet.data)?;
                Ok(Vec::new())
            },
        )
    }

    pub(crate) fn query_streaming_batch(
        &self,
        queries: &[&[Filter]],
        is_query_active: impl FnMut(usize) -> bool,
        mut emit: impl FnMut(Vec<u8>, &[usize]) -> Result<Vec<usize>, Box<dyn Error>>,
    ) -> Result<(), Box<dyn Error>> {
        self.hot_events
            .query_streaming_batch(queries, is_query_active, |packet, query_indexes| {
                emit(packet.data, query_indexes)
            })
    }

    #[cfg(test)]
    pub fn reindex(&self) -> Result<ReindexStats, Box<dyn Error>> {
        self.reindex_with_progress(false, |_| {})
    }

    #[cfg(test)]
    pub fn reindex_all(&self) -> Result<ReindexStats, Box<dyn Error>> {
        self.reindex_with_progress(true, |_| {})
    }

    pub fn reindex_with_progress(
        &self,
        force: bool,
        progress: impl FnMut(ReindexProgress),
    ) -> Result<ReindexStats, Box<dyn Error>> {
        self.hot_events.reindex(force, progress)
    }

    #[cfg(test)]
    pub fn open_at(
        storage_dir: impl Into<PathBuf>,
        hot_max_bytes: u64,
    ) -> Result<Self, Box<dyn Error>> {
        Self::open_at_with_searchable_kinds(storage_dir, hot_max_bytes, None, None)
    }

    pub fn open_at_with_searchable_kinds(
        storage_dir: impl Into<PathBuf>,
        hot_max_bytes: u64,
        compact_workers: Option<NonZeroUsize>,
        searchable_kinds: Option<&[u32]>,
    ) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            hot_events: HotEvents::open_at_with_searchable_kinds(
                storage_dir,
                hot_max_bytes,
                compact_workers,
                searchable_kinds,
            )?,
        })
    }
}

#[derive(Debug, Default)]
pub struct CompactStats {
    pub files: u64,
    pub events: u64,
    pub bytes: u64,
}

#[derive(Debug, Default)]
pub struct ReindexStats {
    pub files: u64,
    pub skipped_files: u64,
    pub events: u64,
}

#[derive(Debug)]
pub struct ReindexProgress {
    pub phase: ReindexProgressPhase,
    pub path: PathBuf,
    pub file_index: u64,
    pub file_total: u64,
    pub events: u64,
}

#[derive(Debug)]
pub enum ReindexProgressPhase {
    Started,
    Finished,
    Skipped,
}

#[cfg(test)]
mod tests;
