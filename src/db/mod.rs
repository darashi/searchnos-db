use crate::ndb_ext::{from_ndb_note, to_ndb_note_buf, verify_note};
use crate::nostr::{EventError, Filter, FilterError};
pub use crate::storage::{CompactStats, ReindexProgress, ReindexProgressPhase, ReindexStats};
use crate::storage::{DEFAULT_HOT_MAX_BYTES, LiveEvent, Storage};
use std::error::Error;
use std::io::{ErrorKind, Read, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

mod snapshot_batch;
mod subscription;

pub use subscription::{StreamItem, Subscription};

const DUMP_LENGTH_PREFIX_BYTES: u64 = std::mem::size_of::<u32>() as u64;

#[derive(Debug, Clone)]
pub struct SearchnosDBOptions {
    pub subscription_capacity: usize,
    pub default_limit: Option<usize>,
    pub max_limit: Option<usize>,
    pub hot_max_bytes: u64,
    /// Maximum number of subscription snapshot batches processed concurrently.
    pub snapshot_workers: NonZeroUsize,
    /// None uses available CPU parallelism, capped by the number of output partitions.
    pub compact_workers: Option<NonZeroUsize>,
    /// None means all event kinds are searchable.
    pub searchable_kinds: Option<Vec<u32>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InsertOptions {
    pub notify_subscribers: bool,
}

impl Default for InsertOptions {
    fn default() -> Self {
        Self {
            notify_subscribers: true,
        }
    }
}

impl Default for SearchnosDBOptions {
    fn default() -> Self {
        Self {
            subscription_capacity: subscription::DEFAULT_SUBSCRIPTION_CAPACITY,
            default_limit: None,
            max_limit: None,
            hot_max_bytes: DEFAULT_HOT_MAX_BYTES,
            snapshot_workers: NonZeroUsize::new(1).expect("one is non-zero"),
            compact_workers: None,
            searchable_kinds: None,
        }
    }
}

pub struct SearchnosDB {
    storage: Arc<Storage>,
    subscriptions: subscription::SubscriptionManager,
    snapshot_batcher: snapshot_batch::SnapshotBatcher,
    default_limit: Option<usize>,
    max_limit: Option<usize>,
}

#[derive(Debug)]
pub enum SearchnosDBError {
    Storage(String),
    Io(std::io::Error),
    ParseEvent(EventError),
    InvalidSignature(EventError),
    EncodeEvent(ndb::Error),
    DecodeEvent(ndb::Error),
    ParseFilters(FilterError),
    EventPayloadTooLarge(usize),
    BatchStatePoisoned,
    SnapshotBatchWorkerStopped,
}

impl std::fmt::Display for SearchnosDBError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(message) => write!(f, "failed to access storage: {message}"),
            Self::Io(err) => write!(f, "failed to read or write data: {err}"),
            Self::ParseEvent(err) => write!(f, "failed to parse nostr event JSON: {err}"),
            Self::InvalidSignature(err) => write!(f, "invalid event signature: {err}"),
            Self::EncodeEvent(err) => write!(f, "failed to convert event to ndb bytes: {err}"),
            Self::DecodeEvent(err) => write!(f, "failed to decode ndb event: {err}"),
            Self::ParseFilters(err) => write!(f, "failed to parse filters JSON: {err}"),
            Self::EventPayloadTooLarge(len) => {
                write!(f, "event payload length exceeds u32: {len} bytes")
            }
            Self::BatchStatePoisoned => f.write_str("batch state is poisoned"),
            Self::SnapshotBatchWorkerStopped => {
                f.write_str("subscription snapshot batch worker stopped")
            }
        }
    }
}

impl Error for SearchnosDBError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::ParseEvent(err) => Some(err),
            Self::EncodeEvent(err) => Some(err),
            Self::ParseFilters(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for SearchnosDBError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<EventError> for SearchnosDBError {
    fn from(err: EventError) -> Self {
        Self::ParseEvent(err)
    }
}

impl From<ndb::Error> for SearchnosDBError {
    fn from(err: ndb::Error) -> Self {
        Self::EncodeEvent(err)
    }
}

impl From<FilterError> for SearchnosDBError {
    fn from(err: FilterError) -> Self {
        Self::ParseFilters(err)
    }
}

/// Counts over the events that queries can see.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseStats {
    pub events: usize,
    /// Total size of the stored `ndb_note` payloads.
    pub event_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DumpProgress {
    pub events_written: u64,
    pub bytes_written: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadProgress {
    pub events_loaded: u64,
    pub bytes_read: u64,
}

impl SearchnosDB {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, SearchnosDBError> {
        Self::open_with_options(path, SearchnosDBOptions::default())
    }

    pub fn open_with_options<P: AsRef<Path>>(
        path: P,
        options: SearchnosDBOptions,
    ) -> Result<Self, SearchnosDBError> {
        let root = path.as_ref();
        let storage = Arc::new(
            Storage::open_at_with_searchable_kinds(
                root,
                options.hot_max_bytes,
                options.compact_workers,
                options.searchable_kinds.as_deref(),
            )
            .map_err(Self::storage_error)?,
        );
        let subscriptions = subscription::SubscriptionManager::new(options.subscription_capacity);
        let snapshot_batcher = snapshot_batch::SnapshotBatcher::start(
            storage.clone(),
            subscriptions.clone(),
            options.snapshot_workers,
        );

        Ok(Self {
            storage,
            subscriptions,
            snapshot_batcher,
            default_limit: options.default_limit,
            max_limit: options.max_limit,
        })
    }

    pub fn subscribe(
        &self,
        filters_json: &str,
    ) -> Result<subscription::Subscription, SearchnosDBError> {
        let filters = self.normalized_storage_filters_from_json(filters_json)?;
        let snapshot_filters = filters.clone();
        let (id, receiver, sender) = self.subscriptions.register(filters);
        let subscription = subscription::Subscription::new(id, receiver, &self.subscriptions);
        if self
            .snapshot_batcher
            .enqueue(snapshot_batch::SnapshotRequest {
                id,
                filters: snapshot_filters,
                sender,
            })
            .is_err()
        {
            self.subscriptions.unregister(id);
            return Err(SearchnosDBError::SnapshotBatchWorkerStopped);
        }

        Ok(subscription)
    }

    pub fn insert_event_json(
        &self,
        event_json: &str,
        options: InsertOptions,
    ) -> Result<(), SearchnosDBError> {
        let note = to_ndb_note_buf(event_json).map_err(Self::note_json_error_to_db_error)?;
        self.insert_note(note.as_ndb_note(), options)
    }

    fn insert_note(
        &self,
        note: ndb::NdbNote<'_>,
        options: InsertOptions,
    ) -> Result<(), SearchnosDBError> {
        verify_note(&note).map_err(Self::verify_error)?;
        let event_json = options
            .notify_subscribers
            .then(|| note.to_json_string())
            .transpose()
            .map_err(SearchnosDBError::DecodeEvent)?;
        let event = self
            .storage
            .append_note(note)
            .map_err(Self::storage_error)?;
        if let Some(json) = event_json {
            self.broadcast_event(&event, &json);
        }
        Ok(())
    }

    pub fn compact(&self) -> Result<CompactStats, SearchnosDBError> {
        self.storage.compact().map_err(Self::storage_error)
    }

    pub fn reindex(&self) -> Result<ReindexStats, SearchnosDBError> {
        self.reindex_with_progress(false, |_| {})
    }

    pub fn reindex_all(&self) -> Result<ReindexStats, SearchnosDBError> {
        self.reindex_with_progress(true, |_| {})
    }

    pub fn reindex_with_progress<F>(
        &self,
        force: bool,
        on_progress: F,
    ) -> Result<ReindexStats, SearchnosDBError>
    where
        F: FnMut(ReindexProgress),
    {
        self.storage
            .reindex_with_progress(force, on_progress)
            .map_err(Self::storage_error)
    }

    pub fn query(&self, filters_json: &str) -> Result<Vec<String>, SearchnosDBError> {
        let mut events = Vec::new();
        self.stream_query(filters_json, |event| {
            events.push(event);
            true
        })?;
        Ok(events)
    }

    pub fn stream_query<F>(
        &self,
        filters_json: &str,
        mut on_event: F,
    ) -> Result<(), SearchnosDBError>
    where
        F: FnMut(String) -> bool,
    {
        let filters = self.normalized_storage_filters_from_json(filters_json)?;
        let result = self.storage.query_streaming(&filters, |packet| {
            let event_json =
                from_ndb_note(&packet).map_err(|err| Box::new(err) as Box<dyn Error>)?;
            if on_event(event_json) {
                Ok(())
            } else {
                Err(Box::new(StopStreaming))
            }
        });
        match result {
            Err(err) if err.downcast_ref::<StopStreaming>().is_none() => {
                Err(Self::storage_error(err))
            }
            _ => Ok(()),
        }
    }

    pub fn dump_events<W: Write>(&self, writer: W) -> Result<u64, SearchnosDBError> {
        self.dump_events_with_progress(writer, |_| {})
    }

    pub fn dump_events_with_progress<W, F>(
        &self,
        mut writer: W,
        mut on_progress: F,
    ) -> Result<u64, SearchnosDBError>
    where
        W: Write,
        F: FnMut(DumpProgress),
    {
        let mut events_written = 0u64;
        let mut bytes_written = 0u64;
        self.storage
            .query_streaming(&[Filter::new()], |payload| {
                let len = Self::write_dump_record(&mut writer, &payload).map_err(Box::new)?;
                events_written += 1;
                bytes_written += DUMP_LENGTH_PREFIX_BYTES + u64::from(len);
                on_progress(DumpProgress {
                    events_written,
                    bytes_written,
                });
                Ok(())
            })
            .map_err(|err| match err.downcast::<SearchnosDBError>() {
                Ok(err) => *err,
                Err(err) => Self::storage_error(err),
            })?;

        writer.flush()?;
        Ok(events_written)
    }

    fn write_dump_record(writer: &mut impl Write, payload: &[u8]) -> Result<u32, SearchnosDBError> {
        let len = u32::try_from(payload.len())
            .map_err(|_| SearchnosDBError::EventPayloadTooLarge(payload.len()))?;
        writer.write_all(&len.to_be_bytes())?;
        writer.write_all(payload)?;
        Ok(len)
    }

    pub fn load_events<R: Read>(&self, reader: R) -> Result<u64, SearchnosDBError> {
        self.load_events_with_progress(reader, |_| {})
    }

    pub fn load_events_with_progress<R, F>(
        &self,
        mut reader: R,
        mut on_progress: F,
    ) -> Result<u64, SearchnosDBError>
    where
        R: Read,
        F: FnMut(LoadProgress),
    {
        let mut records = 0u64;
        let mut loaded = 0u64;
        let mut bytes_read = 0u64;

        while let Some(len) = Self::read_dump_record_length(&mut reader)? {
            bytes_read += DUMP_LENGTH_PREFIX_BYTES;
            let payload_offset = bytes_read;
            // Grow the buffer as bytes arrive, so a corrupt length cannot
            // allocate gigabytes up front.
            let mut payload = Vec::new();
            (&mut reader)
                .take(u64::from(len))
                .read_to_end(&mut payload)?;
            if payload.len() as u64 != u64::from(len) {
                return Err(std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "dump record payload is truncated",
                )
                .into());
            }
            bytes_read += u64::from(len);
            records += 1;

            match self.insert_loaded_dump_record(&payload) {
                Ok(()) => loaded += 1,
                Err(err) if Self::is_load_record_error(&err) => {
                    eprintln!(
                        "warning: skipping dump record {records} at payload offset {payload_offset}: {err}"
                    );
                }
                Err(err) => return Err(err),
            }
            on_progress(LoadProgress {
                events_loaded: loaded,
                bytes_read,
            });
        }

        Ok(loaded)
    }

    pub fn database_stats(&self) -> Result<DatabaseStats, SearchnosDBError> {
        let mut stats = DatabaseStats {
            events: 0,
            event_bytes: 0,
        };
        self.storage
            .query_streaming(&[Filter::new()], |payload| {
                stats.events += 1;
                stats.event_bytes += payload.len();
                Ok(())
            })
            .map_err(Self::storage_error)?;
        Ok(stats)
    }

    fn insert_loaded_dump_record(&self, payload: &[u8]) -> Result<(), SearchnosDBError> {
        let note = ndb::NdbNote::from_bytes(payload).map_err(SearchnosDBError::DecodeEvent)?;
        self.insert_note(note, InsertOptions::default())
    }

    fn broadcast_event(&self, event: &LiveEvent<'_>, event_json: &str) {
        for (id, sender) in self.subscriptions.collect_matching_senders(event) {
            if sender
                .try_send(subscription::StreamItem::Event(event_json.to_owned()))
                .is_err()
            {
                self.subscriptions.unregister(id);
            }
        }
    }

    fn normalized_storage_filters_from_json(
        &self,
        filters_json: &str,
    ) -> Result<Vec<Filter>, SearchnosDBError> {
        let filters = Self::parse_filters_json(filters_json)?;
        if filters.is_empty() {
            return Ok(vec![self.normalize_filter(Filter::new())]);
        }
        // Drop filters that cannot match, so no query scans storage for them.
        Ok(filters
            .into_iter()
            .filter(Filter::can_match)
            .map(|filter| self.normalize_filter(filter))
            .collect())
    }

    fn effective_limit(&self, provided: Option<usize>) -> Option<usize> {
        let mut limit = provided.or(self.default_limit);
        if let Some(max_limit) = self.max_limit {
            limit = Some(limit.unwrap_or(max_limit).min(max_limit));
        }
        limit
    }

    fn normalize_filter(&self, mut filter: Filter) -> Filter {
        filter.limit = self.effective_limit(filter.limit);
        filter
    }

    fn parse_filters_json(filters_json: &str) -> Result<Vec<Filter>, SearchnosDBError> {
        Ok(Filter::from_json(filters_json)?)
    }

    fn read_dump_record_length<R: Read>(reader: &mut R) -> Result<Option<u32>, SearchnosDBError> {
        let mut prefix = [0u8; std::mem::size_of::<u32>()];
        match reader.read(&mut prefix[..1]) {
            Ok(0) => return Ok(None),
            Ok(1) => {}
            Ok(_) => unreachable!("single-byte buffer cannot read more than one byte"),
            Err(err) => return Err(err.into()),
        }

        match reader.read_exact(&mut prefix[1..]) {
            Ok(()) => Ok(Some(u32::from_be_bytes(prefix))),
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "dump record length prefix is truncated",
            )
            .into()),
            Err(err) => Err(err.into()),
        }
    }

    fn note_json_error_to_db_error(err: ndb::Error) -> SearchnosDBError {
        match err {
            ndb::Error::Json(_)
            | ndb::Error::MissingField(_)
            | ndb::Error::InvalidJsonShape(_)
            | ndb::Error::InvalidHex
            | ndb::Error::InvalidUtf8 => {
                SearchnosDBError::ParseEvent(EventError::InvalidJson(err.to_string()))
            }
            err => SearchnosDBError::EncodeEvent(err),
        }
    }

    // A note that nostrwire cannot represent, such as one with an empty tag, is
    // malformed rather than wrongly signed.
    fn verify_error(err: EventError) -> SearchnosDBError {
        match err {
            EventError::InvalidJson(_) => SearchnosDBError::ParseEvent(err),
            err => SearchnosDBError::InvalidSignature(err),
        }
    }

    fn is_load_record_error(err: &SearchnosDBError) -> bool {
        matches!(
            err,
            SearchnosDBError::ParseEvent(_)
                | SearchnosDBError::InvalidSignature(_)
                | SearchnosDBError::DecodeEvent(_)
        )
    }

    fn storage_error(err: impl std::fmt::Display) -> SearchnosDBError {
        SearchnosDBError::Storage(err.to_string())
    }
}

#[derive(Debug)]
struct StopStreaming;

impl std::fmt::Display for StopStreaming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("streaming stopped")
    }
}

impl Error for StopStreaming {}

#[cfg(test)]
mod tests {
    use super::{
        DatabaseStats, InsertOptions, SearchnosDB, SearchnosDBError, SearchnosDBOptions,
        StreamItem, Subscription,
    };
    use crate::nostr::{EventError, Filter, FilterError};
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    struct TestDir {
        path: PathBuf,
    }

    impl TestDir {
        fn new() -> Self {
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock before unix epoch")
                .as_nanos();
            let path = std::env::temp_dir()
                .join(format!("searchnos-db-test-{}-{unique}", std::process::id()));
            fs::create_dir(&path).expect("failed to create temp test directory");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn open_test_db() -> (TestDir, Arc<SearchnosDB>) {
        let dir = TestDir::new();
        let db = SearchnosDB::open(dir.path()).expect("failed to open test db");
        (dir, Arc::new(db))
    }

    fn subscribe(db: &Arc<SearchnosDB>, filters: &[Filter]) -> Subscription {
        db.subscribe(&Filter::to_json(filters))
            .expect("subscribe failed")
    }

    fn query(db: &SearchnosDB, filters: &[Filter]) -> Vec<String> {
        db.query(&Filter::to_json(filters)).expect("query failed")
    }

    fn wait_for_next(subscription: &mut Subscription) -> Option<StreamItem> {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if let Some(item) = subscription.try_next() {
                return Some(item);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_for_eose(subscription: &mut Subscription) {
        match wait_for_next(subscription) {
            Some(StreamItem::Eose) => {}
            Some(StreamItem::Event(event)) => {
                panic!("unexpected snapshot event before EOSE: {event}")
            }
            None => panic!("timed out waiting for EOSE"),
        }
    }

    fn assert_no_live_item(subscription: &mut Subscription) {
        let deadline = Instant::now() + Duration::from_millis(200);
        loop {
            if let Some(item) = subscription.try_next() {
                panic!("unexpected live subscription item: {item:?}");
            }
            if Instant::now() >= deadline {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    // Text notes signed by an independent implementation (libsecp256k1), with
    // `created_at` 10, 20 and so on. The first five share an author.
    const RUST: &str = r#"{"id":"ad164323b1324b2d2d1d3e7f8d7a66b92b5356d76c47b5410019615f748410e3","pubkey":"4fddd8695cc125dd4164178e7d0724d51e7d26abd18aba74313eea32c2a1fb78","created_at":10,"kind":1,"tags":[],"content":"rust language","sig":"e17e28fac1a3cbedff54ac9436958ad94666b78cf6e07377dd828118b5968ccf5be9231d4efe9028710c025f8328abc609b331579d2e2070776a2622dfb4b0da"}"#;
    const NOSTR: &str = r#"{"id":"3f2b0b15e4c3d7aac1c8da93f87cda19784dab3a82b5b3a176e0a3976f38f9b0","pubkey":"4fddd8695cc125dd4164178e7d0724d51e7d26abd18aba74313eea32c2a1fb78","created_at":20,"kind":1,"tags":[],"content":"nostr relay","sig":"59ef6ad1574427284323af6ab276552499688866b3eb0f94426fa54712286673425049115479ec50d53039a09651f97fb1330bebb0892c932831fc59ea35caa6"}"#;
    const RUST_NOSTR: &str = r#"{"id":"827fcc8d181d337db4f084e5d6dc63bf443cf185b12b6be43a1344f9c8961a41","pubkey":"4fddd8695cc125dd4164178e7d0724d51e7d26abd18aba74313eea32c2a1fb78","created_at":30,"kind":1,"tags":[],"content":"rust nostr","sig":"8eda5f93a0a4e4aeada8c87cbd0390439c681d5396ec320e8c65d4caf33c05810b08c3796d9ce90a5242664cf8973e9cc202f0551e889cc6c367c556399719bf"}"#;
    const NEW_RUST: &str = r#"{"id":"3c7be8947b6285ec393102ba81f5707e8b8d63b9d6cc6d5e8d8b9353f0b75aad","pubkey":"4fddd8695cc125dd4164178e7d0724d51e7d26abd18aba74313eea32c2a1fb78","created_at":40,"kind":1,"tags":[],"content":"new rust event","sig":"246de4756e8cd1c34d052f08ca27f7bd999aa9000e67fb69c6d8f20c37fbe6015760aab4dcdecaadddb9b8e5276f0a9e66ac247d913d906826a4f28dde258653"}"#;
    const BACKFILLED: &str = r#"{"id":"55f6183669061d11507c8af1f795788383258274585d7beeda9223aa9bb8c105","pubkey":"4fddd8695cc125dd4164178e7d0724d51e7d26abd18aba74313eea32c2a1fb78","created_at":50,"kind":1,"tags":[],"content":"backfilled event","sig":"fa4c394a493fcec09b1a7b06296c7eedde90c7dae2428f7c2349a1317e759ea90479933fb9fe36f1a1a68b815b069c75e43c6ab356fc154d08b16fcf59e3ea6f"}"#;
    const SUPPRESSED: &str = r#"{"id":"000154d4f84918de74a2e0478420e731115bc69585c84271eed3db099a2fb88f","pubkey":"98a1f54986414d5f4a38555e2bff1f49af2154fb7440669c613947bff6448c47","created_at":60,"kind":1,"tags":[],"content":"suppressed","sig":"2aa4cd9e3010c0a7e9f2623cc182ed65753fafc70319b1edd89c986ba2694b89ad7eeef916d3ad8b15d270a324ae94327aa66562ca129d9d998216873e61fa59"}"#;
    const OTHER: &str = r#"{"id":"6fb79d19f7fb98784e4e818aa0cb5bed539ebc4d4d92b52f87968dde33dbed5c","pubkey":"ba5153a2267f15c132ec1aa760979d54b54956986026bb6bf9591c83e38aa214","created_at":70,"kind":1,"tags":[],"content":"other","sig":"204332c026bfbbdc5e2787a2475e8f20d655f84f45541ae34c028fc373c45914419e6d2d88d560298add65484a6b58cb986d738ae4eea49f443cdf640e24b5c6"}"#;

    fn author(event: &str) -> [u8; 32] {
        nostrwire::Event::from_json(event)
            .expect("fixture parses")
            .pubkey
    }

    fn assert_next_event(subscription: &mut Subscription, expected: &str) {
        assert_eq!(
            wait_for_next(subscription),
            Some(StreamItem::Event(expected.to_owned()))
        );
    }

    fn snapshot_events(subscription: &mut Subscription) -> Vec<String> {
        let mut events = Vec::new();
        loop {
            match wait_for_next(subscription) {
                Some(StreamItem::Event(event)) => events.push(event),
                Some(StreamItem::Eose) => return events,
                None => panic!("timed out waiting for snapshot EOSE"),
            }
        }
    }

    #[test]
    fn subscriptions_handle_distinct_search_terms_and_continue_with_live_events() {
        let (_dir, db) = open_test_db();
        for event in [RUST, NOSTR, RUST_NOSTR] {
            db.insert_event_json(
                event,
                InsertOptions {
                    notify_subscribers: false,
                },
            )
            .expect("insert failed");
        }

        let mut rust_subscription = subscribe(&db, &[Filter::new().search("rust")]);
        let mut nostr_subscription = subscribe(&db, &[Filter::new().search("nostr")]);

        assert_eq!(
            snapshot_events(&mut rust_subscription),
            vec![RUST_NOSTR, RUST]
        );
        assert_eq!(
            snapshot_events(&mut nostr_subscription),
            vec![RUST_NOSTR, NOSTR]
        );

        db.insert_event_json(NEW_RUST, InsertOptions::default())
            .expect("live insert failed");
        assert_next_event(&mut rust_subscription, NEW_RUST);
        assert_no_live_item(&mut nostr_subscription);
    }

    #[test]
    fn normalized_search_terms_match_snapshots_live_inserts_and_dump_loads() {
        let (_dir, db) = open_test_db();
        for event in [RUST, RUST_NOSTR] {
            db.insert_event_json(event, InsertOptions::default())
                .unwrap();
        }
        let mut dump = Vec::new();
        db.dump_events(&mut dump).unwrap();
        let mut subscription = db.subscribe(
            r#"[{"search":"ＮＯＳＴＲ　rust RUST","limit":1},{"search":"rust nostr","limit":0}]"#,
        ).unwrap();
        assert_eq!(snapshot_events(&mut subscription), vec![RUST_NOSTR]);

        // Live delivery ignores snapshot limits and delivers once per subscription.
        for event in [RUST, RUST_NOSTR] {
            db.insert_event_json(event, InsertOptions::default())
                .unwrap();
        }
        assert_next_event(&mut subscription, RUST_NOSTR);
        assert_eq!(subscription.try_next(), None);

        assert_eq!(db.load_events(dump.as_slice()).unwrap(), 2);
        assert_next_event(&mut subscription, RUST_NOSTR);
        assert_eq!(subscription.try_next(), None);
    }

    #[test]
    fn live_search_respects_searchable_kinds_and_empty_terms() {
        let dir = TestDir::new();
        let db = SearchnosDB::open_with_options(
            dir.path(),
            SearchnosDBOptions {
                searchable_kinds: Some(vec![]),
                ..Default::default()
            },
        )
        .unwrap();
        let mut search = db.subscribe(r#"{"search":"rust"}"#).unwrap();
        let mut blank = db
            .subscribe(r#"{"search":" 　","kinds":[1],"limit":0}"#)
            .unwrap();
        wait_for_eose(&mut search);
        wait_for_eose(&mut blank);

        db.insert_event_json(RUST, InsertOptions::default())
            .unwrap();
        assert_next_event(&mut blank, RUST);
        assert_eq!(search.try_next(), None);
    }

    #[test]
    fn subscription_ends_when_the_database_is_dropped() {
        use futures_core::Stream;
        use std::pin::Pin;
        use std::task::{Context, Poll, Waker};

        let (_dir, db) = open_test_db();
        let mut subscription = subscribe(&db, &[Filter::new()]);
        wait_for_eose(&mut subscription);
        drop(db);

        let mut cx = Context::from_waker(Waker::noop());
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match Pin::new(&mut subscription).poll_next(&mut cx) {
                Poll::Ready(None) => return,
                Poll::Ready(Some(item)) => panic!("unexpected item: {item:?}"),
                Poll::Pending if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Poll::Pending => panic!("subscription still open after the database was dropped"),
            }
        }
    }

    #[test]
    fn live_events_are_sent_in_canonical_form() {
        let (_dir, db) = open_test_db();
        let filters = vec![Filter::new().authors([author(RUST)])];
        let mut subscription = subscribe(&db, &filters);
        wait_for_eose(&mut subscription);

        let raw = RUST.replacen('{', r#"{ "unsigned": {"injected": true},  "#, 1);
        db.insert_event_json(&raw, InsertOptions::default())
            .expect("insert failed");

        assert_next_event(&mut subscription, RUST);
        assert_eq!(query(&db, &filters), vec![RUST]);
    }

    const EMPTY_LIST_FILTERS: [&str; 4] = [
        r#"{"ids":[]}"#,
        r#"{"authors":[]}"#,
        r#"{"kinds":[]}"#,
        r##"{"#t":[]}"##,
    ];

    #[test]
    fn queries_match_nothing_for_a_filter_with_an_empty_list() {
        let (_dir, db) = open_test_db();
        db.insert_event_json(RUST, InsertOptions::default())
            .expect("insert failed");
        let rust_id = nostrwire::Event::from_json(RUST).unwrap().id;
        let rust_only = format!(r#"{{"ids":["{}"]}}"#, nostrwire::hex::encode(&rust_id));

        for filter in EMPTY_LIST_FILTERS {
            assert_eq!(
                db.query(&format!("[{filter}]")).unwrap(),
                Vec::<String>::new(),
                "{filter}"
            );
            assert_eq!(
                db.query(&format!("[{filter},{rust_only}]")).unwrap(),
                vec![RUST],
                "{filter}"
            );
        }
    }

    #[test]
    fn subscriptions_match_nothing_for_a_filter_with_an_empty_list() {
        let (_dir, db) = open_test_db();
        db.insert_event_json(RUST, InsertOptions::default())
            .expect("insert failed");
        let mut subscriptions =
            EMPTY_LIST_FILTERS.map(|filter| db.subscribe(&format!("[{filter}]")).unwrap());
        for subscription in &mut subscriptions {
            wait_for_eose(subscription);
        }

        db.insert_event_json(NOSTR, InsertOptions::default())
            .expect("insert failed");

        for subscription in &mut subscriptions {
            assert_no_live_item(subscription);
        }
    }

    #[test]
    fn database_stats_count_the_events_queries_can_see() {
        let (_dir, db) = open_test_db();
        assert_eq!(
            db.database_stats().unwrap(),
            DatabaseStats {
                events: 0,
                event_bytes: 0
            }
        );

        db.insert_event_json(RUST, InsertOptions::default())
            .expect("insert failed");
        let one = db.database_stats().unwrap();
        db.insert_event_json(NOSTR, InsertOptions::default())
            .expect("insert failed");
        let two = db.database_stats().unwrap();

        assert_eq!((one.events, two.events), (1, 2));
        assert!(0 < one.event_bytes && one.event_bytes < two.event_bytes);
    }

    #[test]
    fn stream_query_stops_when_the_callback_returns_false() {
        let (_dir, db) = open_test_db();
        for event in [RUST, NOSTR, RUST_NOSTR] {
            db.insert_event_json(event, InsertOptions::default())
                .expect("insert failed");
        }

        let mut events = Vec::new();
        db.stream_query("[{}]", |event| {
            events.push(event);
            false
        })
        .expect("stream_query failed");

        assert_eq!(events, vec![RUST_NOSTR]);
    }

    #[test]
    fn load_counts_only_the_records_it_stores() {
        let (_source_dir, source) = open_test_db();
        for event in [RUST, NOSTR, RUST_NOSTR] {
            source
                .insert_event_json(event, InsertOptions::default())
                .expect("insert failed");
        }
        let mut dump = Vec::new();
        source.dump_events(&mut dump).expect("dump failed");
        let first_len = u32::from_be_bytes(dump[..4].try_into().unwrap()) as usize;
        let second_id = 4 + first_len + 4 + 4;
        dump[second_id] ^= 1;

        let (_dir, db) = open_test_db();
        assert_eq!(db.load_events(dump.as_slice()).expect("load failed"), 2);
        assert_eq!(query(&db, &[Filter::new()]), vec![RUST_NOSTR, RUST]);
    }

    #[test]
    fn load_keeps_records_before_a_truncated_tail() {
        let (_source_dir, source) = open_test_db();
        for event in [RUST, NOSTR, RUST_NOSTR] {
            source
                .insert_event_json(event, InsertOptions::default())
                .expect("insert failed");
        }
        let mut dump = Vec::new();
        source.dump_events(&mut dump).expect("dump failed");
        dump.pop();

        let (_dir, db) = open_test_db();
        assert!(db.load_events(dump.as_slice()).is_err());
        assert_eq!(query(&db, &[Filter::new()]), vec![RUST_NOSTR, NOSTR]);
    }

    #[test]
    fn dump_reports_an_error_writing_buffered_output() {
        struct FullDisk;

        impl std::io::Write for FullDisk {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("disk full"))
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let (_dir, db) = open_test_db();
        db.insert_event_json(RUST, InsertOptions::default())
            .expect("insert failed");

        assert!(db.dump_events(std::io::BufWriter::new(FullDisk)).is_err());
    }

    #[test]
    fn insert_event_json_can_store_without_live_notification() {
        let (_dir, db) = open_test_db();
        let filters = vec![Filter::new().authors([author(BACKFILLED)])];
        let mut subscription = subscribe(&db, &filters);
        wait_for_eose(&mut subscription);

        db.insert_event_json(
            BACKFILLED,
            InsertOptions {
                notify_subscribers: false,
            },
        )
        .expect("insert failed");

        assert_no_live_item(&mut subscription);
        assert_eq!(query(&db, &filters), vec![BACKFILLED]);

        let mut new_subscription = subscribe(&db, &filters);
        assert_next_event(&mut new_subscription, BACKFILLED);
        assert_eq!(wait_for_next(&mut new_subscription), Some(StreamItem::Eose));
    }

    #[test]
    fn suppressed_insert_does_not_unregister_non_matching_subscriptions() {
        let (_dir, db) = open_test_db();
        let other_filters = vec![Filter::new().authors([author(OTHER)])];
        let mut other_subscription = subscribe(&db, &other_filters);
        wait_for_eose(&mut other_subscription);

        db.insert_event_json(
            SUPPRESSED,
            InsertOptions {
                notify_subscribers: false,
            },
        )
        .expect("suppressed insert failed");
        assert_no_live_item(&mut other_subscription);

        db.insert_event_json(OTHER, InsertOptions::default())
            .expect("other insert failed");
        assert_next_event(&mut other_subscription, OTHER);
    }

    #[test]
    fn insert_rejects_a_tampered_event() {
        let (_dir, db) = open_test_db();
        let tampered = RUST.replace("rust language", "rust languages");
        assert!(matches!(
            db.insert_event_json(&tampered, InsertOptions::default()),
            Err(SearchnosDBError::InvalidSignature(EventError::InvalidId))
        ));
        let bad_sig = RUST.replace("\"sig\":\"e17e", "\"sig\":\"f17e");
        assert!(matches!(
            db.insert_event_json(&bad_sig, InsertOptions::default()),
            Err(SearchnosDBError::InvalidSignature(
                EventError::InvalidSignature
            ))
        ));
    }

    #[test]
    fn query_rejects_unknown_filter_fields() {
        let (_dir, db) = open_test_db();
        assert!(matches!(
            db.query(r#"[{"kinds":[1]},{"foo":"bar"}]"#),
            Err(SearchnosDBError::ParseFilters(FilterError::UnknownField(f))) if f == "foo"
        ));
        let known = r##"[{"ids":[],"authors":[],"kinds":[1],"since":0,"until":1,"limit":1,"search":"x","#t":["rust"],"#T":["Rust"]}]"##;
        assert!(db.query(known).is_ok());
    }

    #[test]
    fn insert_rejects_notes_that_nostrwire_cannot_represent() {
        let (_dir, db) = open_test_db();
        for (kind, tags, expected) in [
            (1, r#"[["t","rust"],[]]"#, "empty"),
            (70_000, "[]", "65535"),
        ] {
            let json = format!(
                r#"{{"id":"{}","pubkey":"{}","created_at":1,"kind":{kind},"tags":{tags},"content":"","sig":"{}"}}"#,
                "00".repeat(32),
                "11".repeat(32),
                "22".repeat(64),
            );
            let result = db.insert_event_json(&json, InsertOptions::default());
            let Err(SearchnosDBError::ParseEvent(EventError::InvalidJson(message))) = result else {
                panic!("kind {kind}, tags {tags}: {result:?}");
            };
            assert!(message.contains(expected), "{message}");
        }
    }
}
