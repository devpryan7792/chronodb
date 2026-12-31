//! Regression tests covering every soundness, deadlock, recovery, locking,
//! indexing, and CLI defect identified in the exhaustive audit.

use std::fs::{self, OpenOptions as FsOpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::mpsc;
use std::time::Duration;

use byteorder::{ByteOrder, LittleEndian as LE};
use chronodb::engine::ring::ChannelOptions;
use chronodb::engine::{Engine, EngineOptions, OpenOptions};
use chronodb::error::ChronoError;
use chronodb::index::MmapManager;
use chronodb::storage::file::{AlignedBuf, CreateOptions, DbFile};
use chronodb::storage::page::{
    page_offset, stamp_page_crc, PAGE_HEADER_SIZE, PAGE_SIZE, PAGE_SIZE_U64,
};
use chronodb::storage::record::{RecordHeader, RECORD_HEADER_SIZE, RH_OFF_TIMESTAMP};
use chronodb::storage::scanner::scan_and_validate;
use chronodb::storage::writer::WriterOptions;

const E: u128 = 0x1234_5678_9ABC_DEF0_0000_0000_0000_0001;

fn no_prealloc_opts() -> EngineOptions {
    EngineOptions {
        preallocate_pages: 0,
        ..EngineOptions::default()
    }
}

#[test]
fn spsc_ring_empty_midpoint_does_not_deadlock() {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("midpoint.cdb");
        let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
        // Record frame is 8 (frame hdr) + 40 (RecordFrame hdr) + payload = 48 + payload.
        // Appending (1 MiB - 48) bytes advances head == tail to exact 1 MiB midpoint
        // of the default 2 MiB ring.
        let half = vec![0x11u8; (1 << 20) - 48];
        let full = vec![0x22u8; 1 << 20];
        assert_eq!(engine.append_at(E, 100, &half).unwrap(), 1);
        assert_eq!(engine.append_at(E, 200, &full).unwrap(), 2);
        let got = engine.get_latest(E).unwrap().unwrap();
        assert_eq!(got.payload(), full.as_slice());
        engine.close(true).unwrap();
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(5))
        .expect("empty-ring midpoint append must not deadlock");
}

#[test]
fn batch_wrap_overhead_does_not_deadlock() {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch_wrap.cdb");
        let opts = EngineOptions {
            preallocate_pages: 0,
            channel: ChannelOptions {
                ring_capacity: 512,
                max_batch_records: 8,
                ..ChannelOptions::default()
            },
            ..EngineOptions::default()
        };
        let engine = Engine::create(&path, opts).unwrap();
        // Drive repeated wraps across a 512-byte ring with batches that nearly fill it.
        for round in 0..40u64 {
            let p1 = vec![round as u8; 120];
            let p2 = vec![round as u8 + 1; 120];
            let lsns = engine
                .append_batch(&[(E, p1.as_slice()), (E, p2.as_slice())])
                .unwrap();
            assert_eq!(lsns.len(), 2);
            // Force odd tail alignments between batches.
            engine.append(E, &[0xAAu8; 31]).unwrap();
        }
        assert_eq!(engine.committed_lsn(), 120);
        engine.close(true).unwrap();
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(5))
        .expect("batch wrap overhead must not deadlock");
}

#[test]
fn invalid_config_options_return_typed_errors() {
    let dir = tempfile::tempdir().unwrap();

    // AlignedBuf::zeroed(0, ...) must reject instead of calling alloc_zeroed(Layout(0, ...)) UB.
    let err = AlignedBuf::zeroed(0, PAGE_SIZE)
        .err()
        .expect("zero-len AlignedBuf must fail");
    assert!(matches!(err, ChronoError::Io(e) if e.kind() == io::ErrorKind::InvalidInput));

    // write_batch_pages == 0
    let opts_zero_pages = EngineOptions {
        channel: ChannelOptions {
            writer: WriterOptions {
                write_batch_pages: 0,
                ..WriterOptions::default()
            },
            ..ChannelOptions::default()
        },
        ..no_prealloc_opts()
    };
    let p1 = dir.path().join("zero_pages.cdb");
    let err = Engine::create(&p1, opts_zero_pages)
        .err()
        .expect("write_batch_pages=0 must fail");
    assert!(matches!(err, ChronoError::Io(e) if e.kind() == io::ErrorKind::InvalidInput));
    assert!(
        !p1.exists(),
        "failed Engine::create must not leave an orphan file"
    );

    // max_batch_records == 0
    let opts_zero_batch = EngineOptions {
        channel: ChannelOptions {
            max_batch_records: 0,
            ..ChannelOptions::default()
        },
        ..no_prealloc_opts()
    };
    let p2 = dir.path().join("zero_batch.cdb");
    let err = Engine::create(&p2, opts_zero_batch)
        .err()
        .expect("max_batch_records=0 must fail");
    assert!(matches!(err, ChronoError::Io(e) if e.kind() == io::ErrorKind::InvalidInput));

    // max_record_payload > u32::MAX
    let opts_huge_cap = EngineOptions {
        channel: ChannelOptions {
            writer: WriterOptions {
                max_record_payload: (u32::MAX as usize) + 1,
                ..WriterOptions::default()
            },
            ..ChannelOptions::default()
        },
        ..no_prealloc_opts()
    };
    let p3 = dir.path().join("huge_cap.cdb");
    let err = Engine::create(&p3, opts_huge_cap)
        .err()
        .expect("max_record_payload > u32::MAX must fail");
    assert!(matches!(err, ChronoError::Io(e) if e.kind() == io::ErrorKind::InvalidInput));

    // DbFile::write_pages overflow
    let p4 = dir.path().join("overflow.cdb");
    let (db, _sb) = DbFile::create(
        &p4,
        &CreateOptions {
            preallocate_pages: 0,
            strict_direct_io: false,
        },
    )
    .unwrap();
    let buf = AlignedBuf::zeroed(PAGE_SIZE, PAGE_SIZE).unwrap();
    assert!(matches!(
        db.write_pages(1, &buf, usize::MAX),
        Err(ChronoError::Io(e)) if e.kind() == io::ErrorKind::InvalidInput
    ));
    assert!(matches!(
        db.write_pages(u64::MAX, &buf, 1),
        Err(ChronoError::Io(e)) if e.kind() == io::ErrorKind::InvalidInput
    ));
}

#[test]
fn scanner_pending_then_zero_then_nonzero_does_not_underflow_or_leave_stale_free_tail() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan_underflow.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    let big = vec![0xABu8; 9_000]; // spans pages 1, 2, 3
    engine.append_at(E, 1_000, &big).unwrap();
    engine.close(true).unwrap();

    // Replace page 2 with all zeros while leaving page 3 non-zero.
    let f = FsOpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(&vec![0u8; PAGE_SIZE], page_offset(2))
        .unwrap();
    f.sync_all().unwrap();
    drop(f);

    let (engine, rep) =
        Engine::open_with(&path, no_prealloc_opts(), OpenOptions { repair: true }).unwrap();
    assert!(!rep.clean);
    assert_eq!(rep.record_count, 0);
    assert_eq!(rep.last_lsn, 0);
    assert_eq!(rep.free_tail_pages, 0);
    assert_eq!(rep.truncated_bytes, 3 * PAGE_SIZE_U64);
    assert_eq!(fs::metadata(&path).unwrap().len(), PAGE_SIZE_U64);
    engine.close(true).unwrap();

    // Case 2: pending on page 1 followed by all-zero pages 2 and 3.
    let path2 = dir.path().join("scan_zero_tail.cdb");
    let engine = Engine::create(&path2, no_prealloc_opts()).unwrap();
    engine.append_at(E, 1_000, &big).unwrap();
    engine.close(true).unwrap();
    let f = FsOpenOptions::new().write(true).open(&path2).unwrap();
    f.write_all_at(&vec![0u8; 2 * PAGE_SIZE], page_offset(2))
        .unwrap();
    f.sync_all().unwrap();
    drop(f);

    let (engine, rep2) =
        Engine::open_with(&path2, no_prealloc_opts(), OpenOptions { repair: true }).unwrap();
    assert!(!rep2.clean);
    assert_eq!(rep2.record_count, 0);
    assert_eq!(
        rep2.free_tail_pages, 0,
        "truncated zero tail must not be reported"
    );
    assert_eq!(fs::metadata(&path2).unwrap().len(), PAGE_SIZE_U64);
    engine.close(true).unwrap();
}

#[test]
fn scanner_validates_entire_page_before_emitting_spanning_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("validate_first.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    // Record 1 spans page 1 -> page 2 (leaves room on page 2 for record 2).
    let span = vec![0x5Au8; 4_200];
    engine.append_at(E, 5_000, &span).unwrap();
    engine.append_at(E + 1, 6_000, b"rec2").unwrap();
    engine.close(true).unwrap();

    // Regress record 2's timestamp on page 2 and re-stamp both CRCs so only
    // timestamp monotonicity catches it AFTER record 1's continuation chunk.
    {
        let (db, _sb) = DbFile::open(&path).unwrap();
        let mut buf = AlignedBuf::zeroed(PAGE_SIZE, PAGE_SIZE).unwrap();
        db.read_page(2, &mut buf).unwrap();
        let bytes = buf.as_mut_slice();
        // Record 1 continuation consumes 4200 - 4020 = 180 bytes after the 32-byte header.
        let rec2_off =
            PAGE_HEADER_SIZE + (4_200 - (PAGE_SIZE - PAGE_HEADER_SIZE - RECORD_HEADER_SIZE));
        LE::write_u64(&mut bytes[rec2_off + RH_OFF_TIMESTAMP..], 4_000);
        let mut hdr = [0u8; RECORD_HEADER_SIZE];
        hdr.copy_from_slice(&bytes[rec2_off..rec2_off + RECORD_HEADER_SIZE]);
        hdr[40..44].fill(0);
        let payload = &bytes[rec2_off + RECORD_HEADER_SIZE..rec2_off + RECORD_HEADER_SIZE + 4];
        let rec_crc = RecordHeader::compute_record_crc(&hdr, payload);
        LE::write_u32(&mut bytes[rec2_off + 40..rec2_off + 44], rec_crc);
        let arr: &mut [u8; PAGE_SIZE] = bytes.try_into().unwrap();
        stamp_page_crc(arr);
        db.write_pages(2, &buf, 1).unwrap();
        db.sync_all().unwrap();
    }

    let (engine, rep) =
        Engine::open_with(&path, no_prealloc_opts(), OpenOptions { repair: true }).unwrap();
    assert!(!rep.clean);
    assert_eq!(rep.record_count, 0, "record 1 must NOT be emitted");
    assert_eq!(rep.last_lsn, 0);
    assert_eq!(fs::metadata(&path).unwrap().len(), PAGE_SIZE_U64);
    assert!(engine.get_latest(E).unwrap().is_none());
    assert_eq!(engine.append_at(E + 2, 7_000, b"fresh").unwrap(), 1);
    engine.close(true).unwrap();

    // Strict reopen succeeds cleanly.
    let (engine, strict) =
        Engine::open_with(&path, no_prealloc_opts(), OpenOptions::default()).unwrap();
    assert!(strict.clean);
    assert_eq!(strict.record_count, 1);
    assert_eq!(
        engine.get_latest(E + 2).unwrap().unwrap().payload(),
        b"fresh"
    );
    engine.close(true).unwrap();
}

#[test]
fn scanner_visitor_error_on_spanning_record_cuts_orphan_head_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("visitor_err_span.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    engine.append_at(E, 1_000, &vec![0x77u8; 5_000]).unwrap();
    engine.close(true).unwrap();

    let (db, _sb) = DbFile::open(&path).unwrap();
    let report = scan_and_validate(&db, true, |_view| {
        Err(ChronoError::CorruptRecord {
            offset: 0,
            reason: "injected".to_string(),
        })
    })
    .unwrap();
    assert_eq!(report.truncated_bytes, Some(2 * PAGE_SIZE_U64));
    assert_eq!(fs::metadata(&path).unwrap().len(), PAGE_SIZE_U64);
}

#[test]
fn append_batch_u64_max_overflow_commits_zero_records() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch_ts_max.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    assert_eq!(engine.append_at(E, u64::MAX - 1, b"seed").unwrap(), 1);
    let err = engine
        .append_batch(&[
            (E, b"b0".as_slice()),
            (E + 1, b"b1".as_slice()),
            (E + 2, b"b2".as_slice()),
        ])
        .unwrap_err();
    assert!(matches!(err, ChronoError::NonMonotonicTimestamp { .. }));
    assert_eq!(engine.committed_lsn(), 1);
    assert!(engine.get_latest(E + 1).unwrap().is_none());
    engine.close(true).unwrap();
}

#[test]
fn timestamp_zero_allowed_on_empty_db_and_enforced_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ts_zero.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    assert_eq!(engine.append_at(E, 0, b"epoch").unwrap(), 1);
    assert!(matches!(
        engine.append_at(E, 0, b"dup"),
        Err(ChronoError::NonMonotonicTimestamp {
            previous: 0,
            current: 0
        })
    ));
    engine.close(true).unwrap();

    let engine = Engine::open(&path, no_prealloc_opts()).unwrap();
    assert!(matches!(
        engine.append_at(E, 0, b"dup-after-reopen"),
        Err(ChronoError::NonMonotonicTimestamp {
            previous: 0,
            current: 0
        })
    ));
    assert_eq!(engine.append_at(E, 1, b"next").unwrap(), 2);
    assert_eq!(engine.get_as_of(E, 0).unwrap().unwrap().payload(), b"epoch");
    engine.close(true).unwrap();
}

#[test]
fn mmap_manager_locks_shared_and_engine_hides_unwritten_preallocation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mmap_lock.cdb");
    let engine = Engine::create(
        &path,
        EngineOptions {
            preallocate_pages: 64,
            ..EngineOptions::default()
        },
    )
    .unwrap();
    // Unwritten preallocated pages must not be exposed via MmapManager.
    assert_eq!(engine.mmap().mapped_len(), PAGE_SIZE_U64);
    engine.close(true).unwrap();

    let mm1 = MmapManager::open(&path, PAGE_SIZE_U64).unwrap();
    let _mm2 = MmapManager::open(&path, PAGE_SIZE_U64).unwrap();
    let _ro = DbFile::open_read_only(&path).unwrap();
    let err = DbFile::open(&path)
        .err()
        .expect("writable open must fail while MmapManager holds LOCK_SH");
    assert!(matches!(err, ChronoError::Io(e) if e.kind() == io::ErrorKind::WouldBlock));
    drop(mm1);
    drop(_mm2);
    drop(_ro);
    // Once all shared locks drop, writable open succeeds again.
    let (_db, _sb) = DbFile::open(&path).unwrap();
}

#[test]
fn scan_history_binary_search_returns_exact_window() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history_window.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    let items: Vec<(u128, &[u8])> = (0..1000).map(|_| (E, b"v".as_slice())).collect();
    engine.append_batch(&items).unwrap();
    let all_ts: Vec<u64> = engine
        .scan_history(E, 0, u64::MAX)
        .unwrap()
        .map(|r| r.unwrap().timestamp_ns())
        .collect();
    assert_eq!(all_ts.len(), 1000);
    let sub_ts: Vec<u64> = engine
        .scan_history(E, all_ts[250], all_ts[260])
        .unwrap()
        .map(|r| r.unwrap().timestamp_ns())
        .collect();
    assert_eq!(sub_ts, all_ts[250..=260]);
    assert_eq!(
        engine
            .scan_history(E, all_ts[260], all_ts[250])
            .unwrap()
            .len(),
        0
    );
    engine.close(true).unwrap();
}
