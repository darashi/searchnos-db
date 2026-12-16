use super::search::{events_fingerprint, read_search_index};
use super::*;
use super::{
    event::read_event_packets_from_path,
    partition::{partition_event_paths, partition_path},
    search::search_index_path,
    sidecar_queue::SidecarUpdateQueue,
    visibility::visibility_store_path,
};
use crate::nostr::{Filter, Kind, Timestamp};
use ndb::NdbNoteBuf;
use std::fs::{self, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn append_packet_keeps_hot_when_under_size_limit() {
    let dir = test_dir("under-limit");
    let hot_path = dir.join("hot.events");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1000).unwrap();
    let note = note("00", 10);

    storage.append_packet(&note).unwrap();

    assert_eq!(fs::read(&hot_path).unwrap(), packet(&note));
    assert!(!search_index_path(&hot_path).exists());
    assert_eq!(partition_event_paths(&partitions_dir).unwrap().len(), 0);
}

#[test]
fn open_recovers_hot_prefix_and_preserves_the_original_file() {
    let first = note("00", 10);
    let later = note("11", 20);
    let mut invalid_note = later.clone();
    invalid_note[151] = 150;
    let partial_packet = packet(&later)[..60].to_vec();
    let mut partial_then_valid = partial_packet.clone();
    partial_then_valid.extend_from_slice(&packet(&later));
    let damaged_suffixes = [
        vec![1, 2, 3],
        partial_packet,
        packet(&invalid_note),
        u32::MAX.to_le_bytes().to_vec(),
        partial_then_valid,
    ];

    for suffix in damaged_suffixes {
        let dir = test_dir("recover-hot-prefix");
        fs::create_dir_all(&dir).unwrap();
        let hot_path = dir.join("hot.events");
        let mut original = packet(&first);
        original.extend_from_slice(&suffix);
        fs::write(&hot_path, &original).unwrap();

        let storage = Storage::open_at(&dir, u64::MAX).unwrap();

        assert_eq!(
            storage.query(&[Filter::new()]).unwrap(),
            vec![first.clone()]
        );
        assert_eq!(fs::read(&hot_path).unwrap(), packet(&first));
        let backups: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("corrupt-")
            })
            .collect();
        assert_eq!(backups.len(), 1);
        assert_eq!(fs::read(&backups[0]).unwrap(), original);

        storage.append_packet(&later).unwrap();
        assert_eq!(fs::read(&hot_path).unwrap(), packets([&first, &later]));
        drop(storage);
        let reopened = Storage::open_at(&dir, u64::MAX).unwrap();
        assert_eq!(
            reopened.query(&[Filter::new()]).unwrap(),
            vec![later.clone(), first.clone()]
        );
        drop(reopened);
        fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn open_recovers_hot_with_no_valid_records() {
    let dir = test_dir("recover-empty-hot-prefix");
    fs::create_dir_all(&dir).unwrap();
    let hot_path = dir.join("hot.events");
    fs::write(&hot_path, [1, 2]).unwrap();

    let storage = Storage::open_at(&dir, u64::MAX).unwrap();

    assert!(storage.query(&[Filter::new()]).unwrap().is_empty());
    assert_eq!(fs::metadata(&hot_path).unwrap().len(), 0);
    let event = note("00", 10);
    storage.append_packet(&event).unwrap();
    assert_eq!(storage.query(&[Filter::new()]).unwrap(), vec![event]);
    drop(storage);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn invalid_append_does_not_modify_hot_file_or_search_index() {
    let dir = test_dir("invalid-hot-append");
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let first = note("00", 10);
    storage.append_packet(&first).unwrap();
    let mut invalid = note("11", 20);
    invalid[151] = 150;

    assert!(storage.append_packet(&invalid).is_err());
    assert_eq!(fs::read(dir.join("hot.events")).unwrap(), packet(&first));
    assert_eq!(storage.query(&[Filter::new()]).unwrap(), vec![first]);
    drop(storage);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn corrupt_partition_is_not_recovered_as_hot_data() {
    for suffix in [vec![1, 2], u32::MAX.to_le_bytes().to_vec()] {
        let dir = test_dir("strict-partition-read");
        let storage = Storage::open_at(&dir, u64::MAX).unwrap();
        let path = partition_path(&dir.join("partitions"), 0);
        let mut original = packet(&note("00", 10));
        original.extend_from_slice(&suffix);
        fs::write(&path, &original).unwrap();

        let error = storage.query(&[Filter::new()]).unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(fs::read(&path).unwrap(), original);
        drop(storage);
        fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn append_packet_compacts_hot_to_created_at_day_partition_when_over_size_limit() {
    let dir = test_dir("over-limit");
    let hot_path = dir.join("hot.events");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();
    let note = note("00", 10);

    storage.append_packet(&note).unwrap();

    assert_eq!(fs::read(&hot_path).unwrap(), Vec::<u8>::new());
    assert_eq!(
        fs::read(partition_path(&partitions_dir, 0)).unwrap(),
        packet(&note)
    );
    assert!(visibility_store_path(&partitions_dir).exists());
}

#[test]
fn open_recovers_orphaned_compacting_hot_file() {
    let dir = test_dir("recover-compacting");
    let partitions_dir = dir.join("partitions");
    fs::create_dir_all(&dir).unwrap();
    fs::create_dir_all(&partitions_dir).unwrap();
    let compacting_path = dir.join("hot.events.compacting-1-0");
    let event = note("00", SECONDS_PER_DAY + 10);
    fs::write(&compacting_path, packet(&event)).unwrap();

    let storage = Storage::open_at(&dir, 1000).unwrap();

    assert!(!compacting_path.exists());
    assert_eq!(
        fs::read(partition_path(&partitions_dir, 1)).unwrap(),
        packet(&event)
    );
    assert_eq!(storage.query(&[Filter::new()]).unwrap(), vec![event]);
}

#[test]
fn open_recovers_damaged_compacting_hot_file_without_reopening_its_backup() {
    let dir = test_dir("recover-damaged-compacting");
    fs::create_dir_all(&dir).unwrap();
    let compacting_path = dir.join("hot.events.compacting-1-0");
    let event = note("00", 10);
    let mut original = packet(&event);
    original.extend_from_slice(&[1, 2]);
    fs::write(&compacting_path, &original).unwrap();

    let storage = Storage::open_at(&dir, u64::MAX).unwrap();

    assert_eq!(
        storage.query(&[Filter::new()]).unwrap(),
        vec![event.clone()]
    );
    assert!(!compacting_path.exists());
    let backups: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("corrupt-")
        })
        .collect();
    assert_eq!(backups.len(), 1);
    assert_eq!(fs::read(&backups[0]).unwrap(), original);
    drop(storage);
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    assert_eq!(storage.query(&[Filter::new()]).unwrap(), vec![event]);
    drop(storage);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn open_exclusively_locks_storage_directory() {
    let dir = test_dir("exclusive-storage-lock");
    let first = Storage::open_at(&dir, 1000).unwrap();

    let err = match Storage::open_at(&dir, 1000) {
        Ok(_) => panic!("opening locked storage unexpectedly succeeded"),
        Err(err) => err,
    };

    assert!(err.to_string().contains("storage.lock"));
    drop(first);
    Storage::open_at(&dir, 1000).unwrap();
}

#[test]
fn sidecar_update_queue_prioritizes_waiting_compaction_over_reindex() {
    let queue = Arc::new(SidecarUpdateQueue::new());
    let active = queue.acquire_reindex().unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();

    {
        let queue = queue.clone();
        let ready_tx = ready_tx.clone();
        let done_tx = done_tx.clone();
        thread::spawn(move || {
            ready_tx.send(()).unwrap();
            let _guard = queue.acquire_compaction().unwrap();
            done_tx.send("compaction").unwrap();
        });
    }
    ready_rx.recv().unwrap();
    thread::sleep(Duration::from_millis(10));

    {
        let queue = queue.clone();
        let ready_tx = ready_tx.clone();
        thread::spawn(move || {
            ready_tx.send(()).unwrap();
            let _guard = queue.acquire_reindex().unwrap();
            done_tx.send("reindex").unwrap();
        });
    }
    ready_rx.recv().unwrap();

    drop(active);

    assert_eq!(done_rx.recv().unwrap(), "compaction");
    assert_eq!(done_rx.recv().unwrap(), "reindex");
}

#[test]
fn compact_sorts_partition_by_nip01_order() {
    let dir = test_dir("sort");
    let hot_path = dir.join("hot.events");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let old = note("11", 10);
    let newer_high_id = note("ff", 20);
    let newer_low_id = note("00", 20);

    storage.append_packet(&old).unwrap();
    storage.append_packet(&newer_high_id).unwrap();
    storage.append_packet(&newer_low_id).unwrap();

    assert_eq!(fs::read(&hot_path).unwrap(), Vec::<u8>::new());
    assert_eq!(
        fs::read(partition_path(&partitions_dir, 0)).unwrap(),
        packets([&newer_low_id, &newer_high_id, &old])
    );
}

#[test]
fn compact_writes_events_to_created_at_day_partitions() {
    let dir = test_dir("multi-day");
    let hot_path = dir.join("hot.events");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let day0 = note("00", 10);
    let day1 = note("11", SECONDS_PER_DAY + 10);

    storage.append_packet(&day0).unwrap();
    storage.append_packet(&day1).unwrap();

    assert_eq!(fs::read(&hot_path).unwrap(), Vec::<u8>::new());
    assert_eq!(
        fs::read(partition_path(&partitions_dir, 0)).unwrap(),
        packet(&day0)
    );
    assert_eq!(
        fs::read(partition_path(&partitions_dir, 1)).unwrap(),
        packet(&day1)
    );
}

#[test]
fn compact_writes_each_event_once() {
    let dir = test_dir("compact-duplicates");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1 << 20).unwrap();
    let event = note("00", 10);

    storage.append_packet(&event).unwrap();
    storage.append_packet(&event).unwrap();
    storage.compact().unwrap();
    storage.append_packet(&event).unwrap();
    storage.compact().unwrap();

    assert_eq!(
        fs::read(partition_path(&partitions_dir, 0)).unwrap(),
        packet(&event)
    );
}

#[test]
fn queries_and_reindex_skip_events_files_that_are_not_partitions() {
    let dir = test_dir("stray-events-file");
    let storage = Storage::open_at(&dir, 1 << 20).unwrap();
    let event = note_with("00", "aa", 10, 1, "[]", "kept");
    storage.append_packet(&event).unwrap();
    storage.compact().unwrap();
    fs::write(
        dir.join("partitions").join("backup.events"),
        b"not a partition",
    )
    .unwrap();

    let filters = [Filter::new().search("kept")];
    assert_eq!(storage.query(&filters).unwrap(), vec![event.clone()]);
    let mut batched = Vec::new();
    storage
        .query_streaming_batch(
            &[filters.as_slice()],
            |_| true,
            |packet, _| {
                batched.push(packet);
                Ok(Vec::new())
            },
        )
        .unwrap();
    assert_eq!(batched, vec![event]);
    storage.reindex_all().unwrap();
}

#[test]
fn ids_query_stops_once_every_id_is_found() {
    let dir = test_dir("ids-query-stops");
    let storage = Storage::open_at(&dir, 1 << 20).unwrap();
    let event = note("00", SECONDS_PER_DAY + 10);
    storage.append_packet(&event).unwrap();
    storage.compact().unwrap();
    fs::write(partition_path(&dir.join("partitions"), 0), b"corrupt").unwrap();

    let filters = [Filter::new().ids([[0; 32], [0; 32]])];
    assert_eq!(storage.query(&filters).unwrap(), vec![event.clone()]);
    let mut batched = Vec::new();
    storage
        .query_streaming_batch(
            &[filters.as_slice()],
            |_| true,
            |packet, _| {
                batched.push(packet);
                Ok(Vec::new())
            },
        )
        .unwrap();
    assert_eq!(batched, vec![event]);
}

#[test]
fn query_intersects_unsorted_id_and_author_lists_with_duplicates() {
    let dir = test_dir("ids-and-authors");
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let older = note_with("00", "ff", 10, 1, "[]", "");
    let newer = note_with("ff", "00", 20, 1, "[]", "");
    storage.append_packet(&older).unwrap();
    storage.compact().unwrap();
    storage.append_packet(&newer).unwrap();
    storage
        .append_packet(&note_with("11", "ff", 30, 1, "[]", ""))
        .unwrap();
    storage
        .append_packet(&note_with("22", "11", 40, 1, "[]", ""))
        .unwrap();

    let query = serde_json::json!({
        "ids": (["ff", "00", "22", "00"].map(|byte| byte.repeat(32))),
        "authors": (["ff", "00", "ff"].map(|byte| byte.repeat(32))),
    });
    let filters = Filter::from_json(&query.to_string()).unwrap();
    assert_eq!(storage.query(&filters).unwrap(), vec![newer, older]);
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn append_succeeds_when_rotating_the_full_hot_file_fails() {
    use std::os::unix::fs::PermissionsExt;

    let dir = test_dir("rotate-fails");
    let storage = Storage::open_at(&dir, 1).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
    let event = note("00", 10);
    let result = storage.append_packet(&event);
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();

    result.unwrap();
    assert_eq!(storage.query(&[Filter::new()]).unwrap(), vec![event]);
}

#[test]
fn compact_can_be_requested_before_hot_reaches_size_limit() {
    let dir = test_dir("manual-compact");
    let hot_path = dir.join("hot.events");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note("00", 10);
    storage.append_packet(&event).unwrap();

    let stats = storage.compact().unwrap();

    assert_eq!(stats.files, 1);
    assert_eq!(stats.events, 1);
    assert_eq!(stats.bytes, packet(&event).len() as u64);
    assert_eq!(fs::read(&hot_path).unwrap(), Vec::<u8>::new());
    assert_eq!(
        fs::read(partition_path(&partitions_dir, 0)).unwrap(),
        packet(&event)
    );
    assert_eq!(storage.query(&[Filter::new()]).unwrap(), vec![event]);
}

#[test]
fn hot_snapshots_skip_unrequested_indexes_even_with_a_rotated_file() {
    let dir = test_dir("hot-snapshot");
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let rotated = note_with("00", "aa", 10, 1, "[]", "rotated event");
    let recent = note_with("11", "aa", 20, 1, "[]", "recent event");
    storage.append_packet(&rotated).unwrap();
    assert!(storage.hot_events.hot_snapshot(false).unwrap().1.is_none());

    // Block the partition write so the rotated file stays registered for queries.
    let partition = partition_path(&dir.join("partitions"), 0);
    fs::create_dir(partition::tmp_partition_path(&partition)).unwrap();
    assert!(storage.compact().is_err());
    storage.append_packet(&recent).unwrap();

    let (packets, index) = storage.hot_events.hot_snapshot(false).unwrap();
    assert!(index.is_none());
    assert_eq!(packets.len(), 2);
    let filters = [Filter::new().limit(1), Filter::new().search("rotated")];
    assert_eq!(
        storage.query(&filters).unwrap(),
        vec![recent.clone(), rotated.clone()]
    );
    assert_visible(&storage, Filter::new(), "event", &[recent, rotated]);
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn partition_event_paths_orders_newest_first() {
    let dir = test_dir("partition-order");
    let partitions_dir = dir.join("partitions");
    fs::create_dir_all(&partitions_dir).unwrap();
    fs::write(partition_path(&partitions_dir, 10), []).unwrap();
    fs::write(partition_path(&partitions_dir, 1), []).unwrap();
    fs::write(partition_path(&partitions_dir, 2), []).unwrap();

    assert_eq!(
        partition_event_paths(&partitions_dir).unwrap(),
        vec![
            (10, partition_path(&partitions_dir, 10)),
            (2, partition_path(&partitions_dir, 2)),
            (1, partition_path(&partitions_dir, 1)),
        ]
    );
}

#[test]
fn query_matches_nip01_filter_fields() {
    let dir = test_dir("query-fields");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let matching = note_with(
        "aa",
        "bb",
        20,
        1,
        r#"[["e","cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"]]"#,
        "hello nostr",
    );
    let other = note_with("dd", "bb", 30, 1, "[]", "hello nostr");
    let matching_event = storage.append_packet(&matching).unwrap();
    let other_event = storage.append_packet(&other).unwrap();

    let filter = Filter::new()
        .authors([[0xbb; 32]])
        .kind(Kind::from(1u16))
        .since(Timestamp::from_secs(20))
        .until(Timestamp::from_secs(20))
        .tag('e', "cc".repeat(32))
        .search("NOSTR");

    assert!(matching_event.matches_filter(&filter).unwrap());
    assert!(!other_event.matches_filter(&filter).unwrap());
    assert_eq!(storage.query(&[filter]).unwrap(), vec![matching]);
}

#[test]
fn query_uses_since_and_until_to_select_partitions() {
    let dir = test_dir("query-time");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let day0 = note("00", 10);
    let day1 = note("11", SECONDS_PER_DAY + 10);
    storage.append_packet(&day0).unwrap();
    storage.append_packet(&day1).unwrap();

    let filter = Filter::new()
        .since(Timestamp::from_secs(SECONDS_PER_DAY))
        .until(Timestamp::from_secs(SECONDS_PER_DAY * 2 - 1));

    assert_eq!(storage.query(&[filter]).unwrap(), vec![day1]);
}

#[test]
fn query_limit_returns_newest_events_in_nip01_order() {
    let dir = test_dir("query-limit");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let old = note("11", 10);
    let newer_high_id = note("ff", SECONDS_PER_DAY + 10);
    let newer_low_id = note("00", SECONDS_PER_DAY + 10);
    storage.append_packet(&old).unwrap();
    storage.append_packet(&newer_high_id).unwrap();
    storage.append_packet(&newer_low_id).unwrap();

    assert_eq!(
        storage.query(&[Filter::new().limit(2)]).unwrap(),
        vec![newer_low_id, newer_high_id]
    );
}

#[test]
fn query_with_only_zero_limits_skips_the_hot_file() {
    let dir = test_dir("query-limit-zero");
    let storage = Storage::open_at(&dir, 1000).unwrap();
    storage.append_packet(&note("00", 10)).unwrap();

    // A partial length prefix makes any attempt to read the hot file fail.
    OpenOptions::new()
        .append(true)
        .open(dir.join("hot.events"))
        .unwrap()
        .write_all(&[1])
        .unwrap();
    let filters = [
        Filter::new().limit(0),
        Filter::new().search("rust").limit(0),
    ];
    assert!(storage.query(&filters).unwrap().is_empty());
    assert!(storage.query(&[Filter::new()]).is_err());
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn query_matches_any_filter_and_deduplicates_results() {
    let dir = test_dir("query-or");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let first = note_with("00", "aa", 10, 1, "[]", "");
    let second = note_with("11", "bb", 20, 2, "[]", "");
    storage.append_packet(&first).unwrap();
    storage.append_packet(&second).unwrap();

    let filters = [
        Filter::new().authors([[0xaa; 32]]),
        Filter::new().kind(Kind::from(2u16)),
        Filter::new().ids([[0x11; 32]]),
    ];

    assert_eq!(storage.query(&filters).unwrap(), vec![second, first]);
}

#[test]
fn query_applies_limit_per_filter_before_or_deduplication() {
    let dir = test_dir("query-or-limit");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let overlap = note_with("00", "aa", 30, 2, "[]", "");
    let author_only = note_with("11", "aa", 20, 1, "[]", "");
    let kind_only = note_with("22", "bb", 10, 2, "[]", "");
    let older_kind_only = note_with("33", "bb", 5, 2, "[]", "");
    storage.append_packet(&author_only).unwrap();
    storage.append_packet(&kind_only).unwrap();
    storage.append_packet(&older_kind_only).unwrap();
    storage.append_packet(&overlap).unwrap();

    let filters = [
        Filter::new().authors([[0xaa; 32]]).limit(1),
        Filter::new().kind(Kind::from(2u16)).limit(2),
    ];

    assert_eq!(storage.query(&filters).unwrap(), vec![overlap, kind_only]);
}

#[test]
fn batched_queries_count_duplicate_copies_once_per_matching_filter() {
    let dir = test_dir("batched-duplicates");
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let both = note_with("00", "aa", 10, 1, "[]", "rust rust");
    let search_only = note_with("11", "bb", 10, 1, "[]", "rust");
    let author_only = note_with("22", "aa", 10, 1, "[]", "other");
    let extra = note_with("33", "aa", 10, 1, "[]", "rust");
    for event in [&extra, &both, &author_only] {
        storage.append_packet(event).unwrap();
    }
    storage.compact().unwrap();
    for event in [&both, &search_only, &both] {
        storage.append_packet(event).unwrap();
    }

    let skipped = [Filter::new().search("other").limit(0)];
    let overlapping = [
        Filter::new().search("rust").limit(2),
        Filter::new().authors([[0xaa; 32]]).limit(2),
    ];
    let search = [Filter::new().search("rust").limit(1)];
    let mut results = Vec::new();
    storage
        .query_streaming_batch(
            &[&skipped, &overlapping, &search],
            |_| true,
            |packet, queries| {
                results.push((packet, queries.to_vec()));
                Ok(Vec::new())
            },
        )
        .unwrap();
    assert_eq!(
        results,
        vec![
            (both, vec![1, 2]),
            (search_only, vec![1]),
            (author_only, vec![1])
        ]
    );
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn batched_query_matches_independent_queries_across_search_terms_and_filters() {
    let dir = test_dir("batched-query");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let newest_both = note_with("00", "aa", 2 * SECONDS_PER_DAY + 30, 1, "[]", "rust nostr");
    let rust_only = note_with(
        "11",
        "aa",
        2 * SECONDS_PER_DAY + 20,
        1,
        "[]",
        "rust language",
    );
    let nostr_only = note_with("22", "bb", 2 * SECONDS_PER_DAY + 10, 2, "[]", "nostr relay");
    let older_both = note_with(
        "33",
        "bb",
        SECONDS_PER_DAY + 10,
        2,
        "[]",
        "rust nostr archive",
    );
    for event in [&older_both, &nostr_only, &rust_only, &newest_both] {
        storage.append_packet(event).unwrap();
    }

    let queries = [
        vec![
            Filter::new().kind(Kind::from(1u16)).search("rust").limit(1),
            Filter::new()
                .kind(Kind::from(2u16))
                .search("nostr")
                .limit(2),
        ],
        vec![Filter::new().search("nostr").limit(2)],
        vec![Filter::new().search("language rust").limit(5)],
        vec![Filter::new().kind(Kind::from(2u16)).limit(1)],
    ];
    let expected = queries
        .iter()
        .map(|filters| storage.query(filters).unwrap())
        .collect::<Vec<_>>();
    let query_slices = queries.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut actual = vec![Vec::new(); queries.len()];

    storage
        .query_streaming_batch(
            &query_slices,
            |_| true,
            |packet, query_indexes| {
                for query_index in query_indexes {
                    actual[*query_index].push(packet.clone());
                }
                Ok(Vec::new())
            },
        )
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn mixed_query_skips_buffered_and_distant_packets_after_reaching_a_limit() {
    let dir = test_dir("mixed-query-read-ahead");
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let newest = note("00", 60);
    let nearby = note_with("22", "aa", 40, 1, "[]", "target nearby");
    let large = note_with("33", "aa", 30, 1, "[]", &"x".repeat(IO_BUFFER_BYTES));
    let distant = note_with("44", "aa", 20, 1, "[]", "target distant");
    let adjacent = note_with("55", "aa", 10, 1, "[]", "target adjacent");
    for event in [
        &newest,
        &note("11", 50),
        &nearby,
        &large,
        &distant,
        &adjacent,
    ] {
        storage.append_packet(event).unwrap();
    }
    storage.compact().unwrap();

    let filters = [Filter::new().limit(1), Filter::new().search("target")];
    assert_eq!(
        storage.query(&filters).unwrap(),
        vec![newest, nearby, distant, adjacent]
    );
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn search_matches_single_character_inside_a_word_after_compaction() {
    let dir = test_dir("search-single-character");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let cat = note_with("00", "aa", 20, 1, "[]", "猫が好き");
    let hello = note_with("11", "aa", 10, 1, "[]", "hello world");
    storage.append_packet(&cat).unwrap();
    storage.append_packet(&hello).unwrap();
    storage.compact().unwrap();

    let queries = [
        vec![Filter::new().search("猫")],
        vec![Filter::new().search("h")],
    ];
    let expected = vec![vec![cat], vec![hello]];
    let actual = queries
        .iter()
        .map(|filters| storage.query(filters).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);

    let query_slices = queries.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut batched = vec![Vec::new(); queries.len()];
    storage
        .query_streaming_batch(
            &query_slices,
            |_| true,
            |packet, query_indexes| {
                for query_index in query_indexes {
                    batched[*query_index].push(packet.clone());
                }
                Ok(Vec::new())
            },
        )
        .unwrap();
    assert_eq!(batched, expected);
}

#[test]
fn hot_search_finds_match_after_a_false_match_across_records() {
    let dir = test_dir("hot-search-across-records");
    let storage = Storage::open_at(&dir, 1 << 20).unwrap();

    let first = note_with("00", "aa", 10, 1, "[]", "xa");
    let second = note_with("11", "aa", 20, 1, "[]", "aab");
    let third = note_with("22", "aa", 30, 1, "[]", "それな草");
    let fourth = note_with("33", "aa", 40, 1, "[]", "草草");
    for event in [&first, &second, &third, &fourth] {
        storage.append_packet(event).unwrap();
    }

    assert_eq!(
        storage.query(&[Filter::new().search("aa")]).unwrap(),
        vec![second]
    );
    assert_eq!(
        storage.query(&[Filter::new().search("草草")]).unwrap(),
        vec![fourth]
    );
}

#[test]
fn hot_search_keeps_empty_records_aligned_across_reopen_and_rotation() {
    let dir = test_dir("hot-search-offsets");
    let open = || Storage::open_at_with_searchable_kinds(&dir, u64::MAX, None, Some(&[1])).unwrap();
    let storage = open();
    let skipped = note_with("00", "aa", 10, 2, "[]", "猫");
    let first = note_with("11", "aa", 20, 1, "[]", "猫と犬");
    let empty = note("22", 30);
    for event in [&skipped, &first, &empty] {
        storage.append_packet(event).unwrap();
    }
    let filters = [Filter::new().search("猫")];
    assert_eq!(
        storage.query(&filters).unwrap(),
        std::slice::from_ref(&first)
    );
    drop(storage);

    let storage = open();
    let second = note_with("33", "aa", 40, 1, "[]", "黒猫");
    storage.append_packet(&second).unwrap();
    assert_eq!(
        storage.query(&filters).unwrap(),
        vec![second, first.clone()]
    );
    storage.compact().unwrap();
    let dog = note_with("44", "aa", 50, 1, "[]", "犬");
    storage.append_packet(&dog).unwrap();
    assert_eq!(
        storage.query(&[Filter::new().search("犬")]).unwrap(),
        vec![dog, first]
    );
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn batched_query_stops_inactive_query_without_affecting_others() {
    let dir = test_dir("batched-query-inactive");
    let storage = Storage::open_at(&dir, 1).unwrap();
    let event = note_with("00", "aa", 10, 1, "[]", "rust nostr");
    storage.append_packet(&event).unwrap();
    let queries = [
        vec![Filter::new().search("rust")],
        vec![Filter::new().search("nostr")],
    ];
    let query_slices = queries.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut actual = vec![Vec::new(); queries.len()];

    storage
        .query_streaming_batch(
            &query_slices,
            |query_index| query_index == 0,
            |packet, query_indexes| {
                for query_index in query_indexes {
                    actual[*query_index].push(packet.clone());
                }
                Ok(Vec::new())
            },
        )
        .unwrap();

    assert_eq!(actual, vec![vec![event], Vec::new()]);
}

#[test]
fn batched_query_stops_partition_scan_when_limits_are_satisfied() {
    let dir = test_dir("batched-query-limit-stop");
    let storage = Storage::open_at(&dir, 1).unwrap();
    let newest = note_with("00", "aa", 20, 1, "[]", "target newest");
    let older = note_with("11", "aa", 10, 1, "[]", "target older");
    storage.append_packet(&older).unwrap();
    storage.append_packet(&newest).unwrap();

    let partition_path = partition_path(&dir.join("partitions"), 0);
    let second_packet_offset = size_of::<u32>() + newest.len();
    let mut partition = OpenOptions::new().write(true).open(partition_path).unwrap();
    partition
        .seek(SeekFrom::Start(second_packet_offset as u64))
        .unwrap();
    partition.write_all(&u32::MAX.to_le_bytes()).unwrap();
    drop(partition);

    let filters = [Filter::new().search("target").limit(1)];
    let mut actual = Vec::new();
    storage
        .query_streaming_batch(
            &[&filters],
            |_| true,
            |packet, _| {
                actual.push(packet);
                Ok(Vec::new())
            },
        )
        .unwrap();

    assert_eq!(actual, vec![newest]);
}

#[test]
fn query_matches_custom_single_letter_tag() {
    let dir = test_dir("query-custom-tag");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let matching = note_with("00", "aa", 10, 1, r#"[["t","rust"]]"#, "");
    let other = note_with("11", "aa", 20, 1, r#"[["t","nostr"]]"#, "");
    storage.append_packet(&matching).unwrap();
    storage.append_packet(&other).unwrap();

    let filter = Filter::new().tag('t', "rust");

    assert_eq!(storage.query(&[filter]).unwrap(), vec![matching]);
}

#[test]
fn query_search_returns_only_latest_replaceable_event() {
    let dir = test_dir("query-replaceable");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let older = note_with("00", "aa", 10, 0, "[]", r#"{"name":"profile old"}"#);
    let newer = note_with(
        "11",
        "aa",
        SECONDS_PER_DAY + 10,
        0,
        "[]",
        r#"{"name":"profile new"}"#,
    );
    storage.append_packet(&older).unwrap();
    storage.append_packet(&newer).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(0u16)).search("profile")])
            .unwrap(),
        vec![newer]
    );
}

/// Arrival orders for an older event and the newer event that hides it.
enum Arrival {
    BothHot,
    BothCompacted,
    OlderArrivesAfterNewerIsCompacted,
}

const ARRIVALS: [Arrival; 3] = [
    Arrival::BothHot,
    Arrival::BothCompacted,
    Arrival::OlderArrivesAfterNewerIsCompacted,
];

fn store_in_order(name: &str, arrival: &Arrival, hidden: &[u8], hiding: &[u8]) -> Storage {
    let storage = Storage::open_at(test_dir(name), 1 << 20).unwrap();
    match arrival {
        Arrival::BothHot => {
            storage.append_packet(hidden).unwrap();
            storage.append_packet(hiding).unwrap();
        }
        Arrival::BothCompacted => {
            storage.append_packet(hidden).unwrap();
            storage.append_packet(hiding).unwrap();
            storage.compact().unwrap();
        }
        Arrival::OlderArrivesAfterNewerIsCompacted => {
            storage.append_packet(hiding).unwrap();
            storage.compact().unwrap();
            storage.append_packet(hidden).unwrap();
        }
    }
    storage
}

/// Checks the streaming and the batched query, with and without a search term.
fn assert_visible(storage: &Storage, filter: Filter, search: &str, expected: &[Vec<u8>]) {
    for filters in [vec![filter.clone()], vec![filter.search(search)]] {
        assert_eq!(storage.query(&filters).unwrap(), expected, "{filters:?}");

        let mut batched = Vec::new();
        storage
            .query_streaming_batch(
                &[filters.as_slice()],
                |_| true,
                |packet, _| {
                    batched.push(packet);
                    Ok(Vec::new())
                },
            )
            .unwrap();
        assert_eq!(batched, expected, "batched {filters:?}");
    }
}

#[test]
fn an_event_in_both_hot_and_a_partition_counts_once_toward_the_limit() {
    let storage = Storage::open_at(test_dir("duplicate-hot-partition"), 1 << 20).unwrap();
    let older = note_with("00", "aa", 10, 1, "[]", "shared text");
    let newer = note_with("11", "aa", 20, 1, "[]", "shared text");
    storage.append_packet(&older).unwrap();
    storage.append_packet(&newer).unwrap();
    storage.compact().unwrap();
    storage.append_packet(&newer).unwrap();

    assert_visible(&storage, Filter::new().limit(2), "shared", &[newer, older]);
}

#[test]
fn queries_hide_superseded_replaceable_events_wherever_they_are_stored() {
    let older = note_with("00", "aa", 10, 0, "[]", r#"{"name":"profile old"}"#);
    let newer = note_with("11", "aa", 20, 0, "[]", r#"{"name":"profile new"}"#);
    for arrival in ARRIVALS {
        let storage = store_in_order("hide-replaceable", &arrival, &older, &newer);
        assert_visible(
            &storage,
            Filter::new().kind(Kind::from(0u16)),
            "profile",
            std::slice::from_ref(&newer),
        );
    }
}

#[test]
fn queries_hide_deleted_events_wherever_they_are_stored() {
    let target = note_with("00", "aa", 10, 1, "[]", "target");
    let deletion = note_with(
        "11",
        "aa",
        20,
        5,
        &format!(r#"[["e","{}"]]"#, "00".repeat(32)),
        "delete",
    );
    for arrival in ARRIVALS {
        let storage = store_in_order("hide-deleted", &arrival, &target, &deletion);
        assert_visible(
            &storage,
            Filter::new().kind(Kind::from(1u16)),
            "target",
            &[],
        );
    }
}

#[test]
fn streaming_query_sees_deletions_and_replacements_compacted_mid_scan() {
    let dir = test_dir("visibility-mid-scan");
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let first = note("11", 40);
    let target = note_with("22", "aa", 30, 1, "[]", "target");
    let profile = note_with("33", "aa", 20, 0, "[]", r#"{"name":"old"}"#);
    let last = note("44", 10);
    for event in [&first, &target, &profile, &last] {
        storage.append_packet(event).unwrap();
    }
    storage.compact().unwrap();

    let deletion = note_with(
        "55",
        "aa",
        50,
        5,
        &format!(r#"[["e","{}"]]"#, "22".repeat(32)),
        "",
    );
    let replacement = note_with("66", "aa", 60, 0, "[]", r#"{"name":"new"}"#);
    let mut results = Vec::new();
    storage
        .query_streaming(&[Filter::new()], |packet| {
            if results.is_empty() {
                storage.append_packet(&deletion)?;
                storage.append_packet(&replacement)?;
                storage.compact()?;
            }
            results.push(packet);
            Ok(())
        })
        .unwrap();

    assert_eq!(results, vec![first, last]);
    drop(storage);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn query_search_returns_lowest_id_for_replaceable_timestamp_tie() {
    let dir = test_dir("query-replaceable-tie");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let high_id = note_with("ff", "aa", 10, 0, "[]", r#"{"name":"profile"}"#);
    let low_id = note_with("00", "aa", 10, 0, "[]", r#"{"name":"profile"}"#);
    storage.append_packet(&high_id).unwrap();
    storage.append_packet(&low_id).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(0u16)).search("profile")])
            .unwrap(),
        vec![low_id]
    );
}

#[test]
fn query_search_returns_only_latest_addressable_event_per_d_tag() {
    let dir = test_dir("query-addressable");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let older = note_with(
        "00",
        "aa",
        10,
        30_023,
        r#"[["d","post"],["title","old"]]"#,
        "post old",
    );
    let newer = note_with(
        "11",
        "aa",
        SECONDS_PER_DAY + 10,
        30_023,
        r#"[["d","post"],["title","new"]]"#,
        "post new",
    );
    let other_d = note_with(
        "22",
        "aa",
        20,
        30_023,
        r#"[["d","other"],["title","other"]]"#,
        "post other",
    );
    storage.append_packet(&older).unwrap();
    storage.append_packet(&newer).unwrap();
    storage.append_packet(&other_d).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(30_023u16)).search("post")])
            .unwrap(),
        vec![newer, other_d]
    );
}

#[test]
fn reindex_handles_addressable_event_with_unindexed_long_d_tag() {
    let dir = test_dir("long-d-tag");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let long_d = "x".repeat(600);
    let older = note_with(
        "00",
        "aa",
        10,
        30_023,
        &format!(r#"[["d","{long_d}"]]"#),
        "long d older",
    );
    let newer = note_with(
        "11",
        "aa",
        SECONDS_PER_DAY + 10,
        30_023,
        &format!(r#"[["d","{long_d}"]]"#),
        "long d newer",
    );
    storage.append_packet(&older).unwrap();
    storage.append_packet(&newer).unwrap();

    let stats = storage.reindex_all().unwrap();

    assert_eq!(stats.events, 2);
    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(30_023u16)).search("long")])
            .unwrap(),
        vec![newer]
    );
}

#[test]
fn query_hides_event_deleted_by_same_pubkey() {
    let dir = test_dir("query-delete-e");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let target = note_with("00", "aa", 10, 1, "[]", "target");
    let deletion = note_with(
        "11",
        "aa",
        SECONDS_PER_DAY + 10,
        5,
        &format!(r#"[["e","{}"]]"#, "00".repeat(32)),
        "delete",
    );
    storage.append_packet(&target).unwrap();
    storage.append_packet(&deletion).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(1u16)).search("target")])
            .unwrap(),
        Vec::<Vec<u8>>::new()
    );
    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(5u16)).search("delete")])
            .unwrap(),
        vec![deletion]
    );
}

#[test]
fn deletion_with_non_ascii_64_byte_tag_values_does_not_break_storage() {
    let dir = test_dir("query-delete-non-ascii");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let value = format!("a\u{e9}{}", "a".repeat(61));
    assert_eq!(value.len(), 64);
    let target = note_with("00", "aa", 10, 1, "[]", "target");
    let deletion = note_with(
        "11",
        "aa",
        20,
        5,
        &format!(r#"[["e","{value}"],["a","30023:{value}:d"]]"#),
        "delete",
    );
    storage.append_packet(&target).unwrap();
    storage.append_packet(&deletion).unwrap();

    let search = [Filter::new().kind(Kind::from(1u16)).search("target")];
    assert_eq!(storage.query(&search).unwrap(), vec![target.clone()]);
    storage.compact().unwrap();
    drop(storage);

    let storage = Storage::open_at(&dir, 1).unwrap();
    assert_eq!(storage.query(&search).unwrap(), vec![target]);
}

#[test]
fn query_does_not_hide_event_deleted_by_different_pubkey() {
    let dir = test_dir("query-delete-e-other-pubkey");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let target = note_with("00", "aa", 10, 1, "[]", "target");
    let deletion = note_with(
        "11",
        "bb",
        SECONDS_PER_DAY + 10,
        5,
        &format!(r#"[["e","{}"]]"#, "00".repeat(32)),
        "delete",
    );
    storage.append_packet(&target).unwrap();
    storage.append_packet(&deletion).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(1u16)).search("target")])
            .unwrap(),
        vec![target]
    );
}

#[test]
fn query_hides_addressable_event_deleted_by_a_tag() {
    let dir = test_dir("query-delete-a");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let target = note_with("00", "aa", 10, 30_023, r#"[["d","post"]]"#, "target");
    let deletion = note_with(
        "11",
        "aa",
        SECONDS_PER_DAY + 10,
        5,
        &format!(r#"[["a","30023:{}:post"]]"#, "aa".repeat(32)),
        "delete",
    );
    storage.append_packet(&target).unwrap();
    storage.append_packet(&deletion).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(30_023u16)).search("target")])
            .unwrap(),
        Vec::<Vec<u8>>::new()
    );
}

#[test]
fn query_limit_skips_hidden_newer_events() {
    let dir = test_dir("query-limit-hidden");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let visible = note_with("00", "aa", 10, 1, "[]", "event visible");
    let hidden = note_with("11", "aa", SECONDS_PER_DAY + 10, 1, "[]", "event hidden");
    let deletion = note_with(
        "22",
        "aa",
        SECONDS_PER_DAY * 2 + 10,
        5,
        &format!(r#"[["e","{}"]]"#, "11".repeat(32)),
        "delete",
    );
    storage.append_packet(&visible).unwrap();
    storage.append_packet(&hidden).unwrap();
    storage.append_packet(&deletion).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new()
                .kind(Kind::from(1u16))
                .search("event")
                .limit(1)])
            .unwrap(),
        vec![visible]
    );
}

#[test]
fn query_search_normalizes_content_and_matches_all_terms() {
    let dir = test_dir("query-search-normalized");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let matching = note_with("00", "aa", 10, 1, "[]", "Ｈｅｌｌｏ　　WORLD");
    let other = note_with("11", "aa", 20, 1, "[]", "hello nostr");
    storage.append_packet(&matching).unwrap();
    storage.append_packet(&other).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().search("world   hello")])
            .unwrap(),
        vec![matching]
    );
}

#[test]
fn live_event_matches_filter_using_indexed_text() {
    let dir = test_dir("packet-matches-search");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let packet = note_with("00", "aa", 10, 1, "[]", "Ｈｅｌｌｏ　　WORLD");
    let event = storage.append_packet(&packet).unwrap();

    assert!(
        event
            .matches_filter(&Filter::new().search("world   hello"))
            .unwrap()
    );
    assert!(
        !event
            .matches_filter(&Filter::new().search("hello missing"))
            .unwrap()
    );
}

#[test]
fn query_search_does_not_match_when_any_term_is_missing() {
    let dir = test_dir("query-search-and");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    storage
        .append_packet(&note_with("00", "aa", 10, 1, "[]", "hello world"))
        .unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().search("hello missing")])
            .unwrap(),
        Vec::<Vec<u8>>::new()
    );
}

#[test]
fn query_search_indexes_all_kinds_by_default() {
    let dir = test_dir("query-search-all-kinds");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let newer = note_with("11", "aa", 20, 2, "[]", "delete target");
    let older = note_with("00", "aa", 10, 5, "[]", "delete target");
    storage.append_packet(&older).unwrap();
    storage.append_packet(&newer).unwrap();

    assert_eq!(
        storage.query(&[Filter::new().search("delete")]).unwrap(),
        vec![newer, older]
    );
}

#[test]
fn query_search_indexes_no_kinds_when_explicitly_empty() {
    let dir = test_dir("query-search-no-kinds");
    let storage = Storage::open_at_with_searchable_kinds(&dir, 1000, None, Some(&[])).unwrap();

    storage
        .append_packet(&note_with("00", "aa", 10, 1, "[]", "delete target"))
        .unwrap();

    assert_eq!(
        storage.query(&[Filter::new().search("delete")]).unwrap(),
        Vec::<Vec<u8>>::new()
    );
}

#[test]
fn reindex_rebuilds_sidecar_when_searchable_kinds_change() {
    let dir = test_dir("query-search-kinds-change");

    let kind1 = note_with("00", "aa", SECONDS_PER_DAY + 10, 1, "[]", "target text");
    let kind2 = note_with("11", "aa", SECONDS_PER_DAY + 20, 2, "[]", "target text");

    {
        let storage = Storage::open_at_with_searchable_kinds(&dir, 1, None, Some(&[1])).unwrap();
        storage.append_packet(&kind1).unwrap();
        storage.append_packet(&kind2).unwrap();

        assert_eq!(
            storage.query(&[Filter::new().search("target")]).unwrap(),
            vec![kind1.clone()]
        );
    }

    let storage = Storage::open_at_with_searchable_kinds(&dir, 1, None, Some(&[2])).unwrap();

    // Until reindex, search follows the text the stale sidecar indexed.
    assert_eq!(
        storage.query(&[Filter::new().search("target")]).unwrap(),
        vec![kind1]
    );

    storage.reindex().unwrap();

    assert_eq!(
        storage.query(&[Filter::new().search("target")]).unwrap(),
        vec![kind2]
    );
}

#[test]
fn query_search_uses_kind_0_metadata_values() {
    let dir = test_dir("query-search-kind0");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let matching = note_with(
        "00",
        "aa",
        10,
        0,
        "[]",
        r#"{"name":"Alice","about":"Rust Developer","ignored":["Tokyo"]}"#,
    );
    let other = note_with(
        "11",
        "bb",
        20,
        0,
        "[]",
        r#"{"name":"Bob","about":"Nostr User"}"#,
    );
    storage.append_packet(&matching).unwrap();
    storage.append_packet(&other).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new()
                .kind(Kind::from(0u16))
                .search("developer alice")])
            .unwrap(),
        vec![matching]
    );
}

#[test]
fn query_search_ignores_non_string_kind_0_metadata_values() {
    let dir = test_dir("query-search-kind0-non-string");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note_with(
        "00",
        "aa",
        10,
        0,
        "[]",
        r#"{"name":"Alice","ignored":["Tokyo"],"bot":true,"age":30,"extra":{"city":"Osaka"},"none":null}"#,
    );
    storage.append_packet(&event).unwrap();

    for query in ["tokyo", "osaka", "true", "30"] {
        assert_eq!(
            storage.query(&[Filter::new().search(query)]).unwrap(),
            Vec::<Vec<u8>>::new(),
            "{query}"
        );
    }
    // The string fields beside them are still indexed.
    assert_eq!(
        storage.query(&[Filter::new().search("alice")]).unwrap(),
        vec![event]
    );
}

#[test]
fn query_search_does_not_match_across_kind_0_metadata_fields() {
    let dir = test_dir("query-search-kind0-fields");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note_with("00", "aa", 10, 0, "[]", r#"{"name":"ab","about":"cd"}"#);
    storage.append_packet(&event).unwrap();

    assert_eq!(
        storage.query(&[Filter::new().search("bc")]).unwrap(),
        Vec::<Vec<u8>>::new()
    );
}

#[test]
fn query_search_uses_kind_30023_title_and_summary_tags() {
    let dir = test_dir("query-search-kind30023");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note_with(
        "00",
        "aa",
        10,
        30_023,
        r#"[["title","Rust Title"],["summary","Nostr Summary"]]"#,
        "Long form body",
    );
    storage.append_packet(&event).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().search("summary body title")])
            .unwrap(),
        vec![event]
    );
}

fn search_hits(storage: &Storage, query: &str) -> usize {
    storage.query(&[Filter::new().search(query)]).unwrap().len()
}

#[test]
fn query_search_uses_kind_2003_title_tag() {
    let dir = test_dir("query-search-kind2003");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note_with(
        "00",
        "aa",
        10,
        2003,
        r#"[["title","Pride and Prejudice 2026 S01E01"],["x","7c6c60b0"],["file","Pride.mkv","100"]]"#,
        "A new adaptation of the novel by Austen.",
    );
    storage.append_packet(&event).unwrap();

    assert_eq!(search_hits(&storage, "pride and prejudice 2026"), 1);
    assert_eq!(search_hits(&storage, "austen"), 1);
    // Tags not listed for the kind stay out of the index.
    assert_eq!(search_hits(&storage, "7c6c60b0"), 0);
}

#[test]
fn query_search_uses_tag_text_at_listed_position() {
    let dir = test_dir("query-search-kind1068");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note_with(
        "00",
        "aa",
        10,
        1068,
        r#"[["option","qj518h583","Yay"],["option","gga6cdnqj","Nay"]]"#,
        "Pineapple on pizza?",
    );
    storage.append_packet(&event).unwrap();

    assert_eq!(search_hits(&storage, "nay"), 1);
    assert_eq!(search_hits(&storage, "qj518h583"), 0);
}

#[test]
fn query_search_ignores_tags_of_kinds_without_listed_tags() {
    let dir = test_dir("query-search-unlisted-tags");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    // NIP-57 zap receipts carry a JSON zap request in `description`.
    let zap_receipt = note_with(
        "00",
        "aa",
        10,
        9735,
        r#"[["description","{\"content\":\"hidden words\"}"]]"#,
        "",
    );
    // NIP-14 subjects of text notes are not indexed.
    let text_note = note_with(
        "11",
        "aa",
        11,
        1,
        r#"[["subject","secret subject"]]"#,
        "body",
    );
    storage.append_packet(&zap_receipt).unwrap();
    storage.append_packet(&text_note).unwrap();

    assert_eq!(search_hits(&storage, "hidden"), 0);
    assert_eq!(search_hits(&storage, "secret"), 0);
    assert_eq!(search_hits(&storage, "body"), 1);
}

#[test]
fn query_search_uses_listed_json_content_fields() {
    let dir = test_dir("query-search-kind40");
    let storage = Storage::open_at(&dir, 1000).unwrap();

    let event = note_with(
        "00",
        "aa",
        10,
        40,
        "[]",
        r#"{"name":"Demo Channel","about":"A test channel.","picture":"https://example.com/cat.png"}"#,
    );
    storage.append_packet(&event).unwrap();

    assert_eq!(search_hits(&storage, "demo channel"), 1);
    assert_eq!(search_hits(&storage, "test"), 1);
    assert_eq!(search_hits(&storage, "cat.png"), 0);
    assert_eq!(search_hits(&storage, "picture"), 0);
}

#[test]
fn reindex_rebuilds_missing_search_sidecars() {
    let dir = test_dir("reindex");
    let hot_path = dir.join("hot.events");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let hot = note_with("00", "aa", 10, 1, "[]", "hot searchable");
    let partitioned = note_with(
        "11",
        "aa",
        SECONDS_PER_DAY + 10,
        1,
        "[]",
        "partition searchable",
    );
    storage.append_packet(&hot).unwrap();
    storage.append_packet(&partitioned).unwrap();

    assert!(!search_index_path(&hot_path).exists());
    fs::remove_file(search_index_path(&partition_path(&partitions_dir, 1))).unwrap();

    let stats = storage.reindex().unwrap();

    assert_eq!(stats.files, 1);
    assert_eq!(stats.skipped_files, 1);
    assert_eq!(stats.events, 1);
    assert_eq!(
        storage.query(&[Filter::new().search("partition")]).unwrap(),
        vec![partitioned.clone()]
    );
    assert_eq!(
        storage.query(&[Filter::new().search("hot")]).unwrap(),
        vec![hot.clone()]
    );

    let stats = storage.reindex_all().unwrap();

    assert_eq!(stats.files, 2);
    assert_eq!(stats.skipped_files, 0);
    assert_eq!(stats.events, 2);
    assert_eq!(
        storage.query(&[Filter::new().search("partition")]).unwrap(),
        vec![partitioned]
    );
    assert_eq!(
        storage.query(&[Filter::new().search("hot")]).unwrap(),
        vec![hot]
    );
}

#[test]
fn query_rebuilds_partition_when_search_sidecar_is_missing() {
    let dir = test_dir("query-missing-search-sidecar");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let partitioned = note_with(
        "00",
        "aa",
        SECONDS_PER_DAY + 10,
        1,
        "[]",
        "missing sidecar searchable",
    );
    storage.append_packet(&partitioned).unwrap();
    fs::remove_file(search_index_path(&partition_path(&partitions_dir, 1))).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().search("searchable")])
            .unwrap(),
        vec![partitioned]
    );
}

#[test]
fn batched_query_rebuilds_partition_when_search_sidecar_is_missing() {
    let dir = test_dir("batched-query-missing-search-sidecar");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();
    let partitioned = note_with(
        "00",
        "aa",
        SECONDS_PER_DAY + 10,
        1,
        "[]",
        "missing sidecar searchable",
    );
    storage.append_packet(&partitioned).unwrap();
    let search_path = search_index_path(&partition_path(&partitions_dir, 1));
    fs::remove_file(&search_path).unwrap();
    let filters = [Filter::new().search("searchable")];
    let mut actual = Vec::new();

    storage
        .query_streaming_batch(
            &[&filters],
            |_| true,
            |packet, _| {
                actual.push(packet);
                Ok(Vec::new())
            },
        )
        .unwrap();

    assert_eq!(actual, vec![partitioned]);
    assert!(search_path.exists());
}

#[test]
fn search_query_allows_empty_visibility_store() {
    let dir = test_dir("visibility-rebuild");
    let partitions_dir = dir.join("partitions");
    {
        let storage = Storage::open_at(&dir, 1).unwrap();
        storage
            .append_packet(&note_with(
                "00",
                "aa",
                SECONDS_PER_DAY + 10,
                0,
                "[]",
                r#"{"name":"profile"}"#,
            ))
            .unwrap();
    }

    let visibility_path = visibility_store_path(&partitions_dir);
    fs::remove_dir_all(&visibility_path).unwrap();

    let storage = Storage::open_at(&dir, 1).unwrap();

    assert!(visibility_path.exists());
    let event = note_with(
        "00",
        "aa",
        SECONDS_PER_DAY + 10,
        0,
        "[]",
        r#"{"name":"profile"}"#,
    );

    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(0u16)).search("profile")])
            .unwrap(),
        vec![event.clone()]
    );
    assert!(visibility_path.exists());

    drop(storage);
    let storage = Storage::open_at(&dir, 1).unwrap();
    storage.reindex().unwrap();
    assert_eq!(
        storage
            .query(&[Filter::new().kind(Kind::from(0u16)).search("profile")])
            .unwrap(),
        vec![event]
    );
}

#[test]
fn reindex_ignores_deletion_tags_with_non_text_names() {
    let dir = test_dir("deletion-tag-non-text-name");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let invalid_deletion = note_with(
        "00",
        "aa",
        SECONDS_PER_DAY + 10,
        5,
        r#"[["abababababababababababababababababababababababababababababababab"]]"#,
        "",
    );
    storage.append_packet(&invalid_deletion).unwrap();

    let stats = storage.reindex_all().unwrap();

    assert_eq!(stats.files, 1);
    assert_eq!(stats.events, 1);
}

#[test]
fn query_rebuilds_invalid_search_sidecar() {
    let dir = test_dir("query-rebuild-search");
    let partitions_dir = dir.join("partitions");
    let storage = Storage::open_at(&dir, 1).unwrap();

    let event = note_with(
        "00",
        "aa",
        SECONDS_PER_DAY + 10,
        1,
        "[]",
        "rebuildable search text",
    );
    storage.append_packet(&event).unwrap();

    let search_path = search_index_path(&partition_path(&partitions_dir, 1));
    fs::write(&search_path, b"stale search sidecar").unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().search("rebuildable")])
            .unwrap(),
        vec![event]
    );
    assert!(search_path.exists());
    assert!(
        read_search_index(
            &search_path,
            events_fingerprint(
                &read_event_packets_from_path(&partition_path(&partitions_dir, 1)).unwrap()
            )
        )
        .is_ok()
    );
}

#[test]
fn open_rebuilds_invalid_search_sidecar() {
    let dir = test_dir("open-rebuild-search");
    let partitions_dir = dir.join("partitions");
    let event = note_with(
        "00",
        "aa",
        SECONDS_PER_DAY + 10,
        1,
        "[]",
        "rebuildable search text",
    );

    {
        let storage = Storage::open_at(&dir, 1).unwrap();
        storage.append_packet(&event).unwrap();
    }

    let search_path = search_index_path(&partition_path(&partitions_dir, 1));
    fs::write(&search_path, b"stale search sidecar").unwrap();
    let storage = Storage::open_at(&dir, 1).unwrap();

    assert_eq!(
        storage
            .query(&[Filter::new().search("rebuildable")])
            .unwrap(),
        vec![event]
    );
    assert!(
        read_search_index(
            &search_path,
            events_fingerprint(
                &read_event_packets_from_path(&partition_path(&partitions_dir, 1)).unwrap()
            )
        )
        .is_ok()
    );
}

/// Compacts one searchable event and stamps its sidecar with the rules hash
/// that sidecars carried before text rules were versioned.
fn storage_with_sidecar_from_earlier_text_rules(name: &str) -> (Storage, Vec<u8>, PathBuf) {
    const UNVERSIONED_ALL_KINDS_HASH: u64 = 0xe6f0_9b19_0519_daa4;
    const RULES_HASH_OFFSET: u64 = 32;

    let dir = test_dir(name);
    let storage = Storage::open_at(&dir, 1).unwrap();
    let event = note_with("00", "aa", SECONDS_PER_DAY + 10, 1, "[]", "indexed text");
    storage.append_packet(&event).unwrap();

    let search_path = search_index_path(&partition_path(&dir.join("partitions"), 1));
    let mut sidecar = OpenOptions::new().write(true).open(&search_path).unwrap();
    sidecar.seek(SeekFrom::Start(RULES_HASH_OFFSET)).unwrap();
    sidecar
        .write_all(&UNVERSIONED_ALL_KINDS_HASH.to_le_bytes())
        .unwrap();
    (storage, event, search_path)
}

#[test]
fn reindex_rebuilds_sidecars_written_under_earlier_text_rules() {
    let (storage, _, _) =
        storage_with_sidecar_from_earlier_text_rules("reindex-earlier-text-rules");

    let stats = storage.reindex().unwrap();

    assert_eq!((stats.files, stats.skipped_files), (1, 0));
}

#[test]
fn queries_search_sidecars_from_earlier_text_rules_without_rebuilding_them() {
    let (storage, event, search_path) =
        storage_with_sidecar_from_earlier_text_rules("query-earlier-text-rules");
    let stale_sidecar = fs::read(&search_path).unwrap();

    assert_visible(&storage, Filter::new(), "indexed", &[event]);

    assert_eq!(fs::read(&search_path).unwrap(), stale_sidecar);
}

fn packet(data: &[u8]) -> Vec<u8> {
    let mut packet = Vec::with_capacity(size_of::<u32>() + data.len());
    packet.extend_from_slice(&(data.len() as u32).to_le_bytes());
    packet.extend_from_slice(data);
    packet
}

fn packets<const N: usize>(items: [&[u8]; N]) -> Vec<u8> {
    let mut packets = Vec::new();
    for item in items {
        packets.extend_from_slice(&packet(item));
    }
    packets
}

fn note(id_byte: &str, created_at: u64) -> Vec<u8> {
    note_with(id_byte, "11", created_at, 1, "[]", "")
}

fn note_with(
    id_byte: &str,
    pubkey_byte: &str,
    created_at: u64,
    kind: u16,
    tags_json: &str,
    content: &str,
) -> Vec<u8> {
    let id = id_byte.repeat(32);
    let pubkey = pubkey_byte.repeat(32);
    let sig = "22".repeat(64);
    let content_json = serde_json::to_string(content).unwrap();
    let json = format!(
        r#"{{"id":"{id}","pubkey":"{pubkey}","created_at":{created_at},"kind":{kind},"tags":{tags_json},"content":{content_json},"sig":"{sig}"}}"#
    );
    NdbNoteBuf::from_json(&json).unwrap().into_bytes()
}

#[test]
fn storage_lock_admits_one_opener_at_a_time() {
    let dir = test_dir("storage-lock");
    fs::create_dir_all(&dir).unwrap();
    let storage = Storage::open_at(&dir, u64::MAX).unwrap();
    let err = Storage::open_at(&dir, u64::MAX)
        .err()
        .expect("second open must fail");
    assert!(err.to_string().contains("lock storage"), "{err}");
    drop(storage);
    drop(Storage::open_at(&dir, u64::MAX).unwrap());
    fs::remove_dir_all(&dir).unwrap();
}

fn test_dir(name: &str) -> PathBuf {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("searchnos-{name}-{unique}"))
}
