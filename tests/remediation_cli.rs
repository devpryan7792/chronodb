//! Subprocess (`Command::new` / `pre_exec`) regression tests isolated from
//! `tests/remediation_regressions.rs` so `fork()..execve()` windows cannot
//! transiently retain `flock` descriptors belonging to concurrent in-process
//! tests.

use std::io;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::Mutex;

use chronodb::engine::ring::ChannelOptions;
use chronodb::engine::{Engine, EngineOptions};
use chronodb::error::ChronoError;
use chronodb::storage::file::{CreateOptions, DbFile};
use chronodb::storage::writer::{PageWriter, StagedRecord, WriterOptions};

const E: u128 = 0x1234_5678_9ABC_DEF0_0000_0000_0000_0001;

// Serialize tests within this binary so `fork()` in one test cannot briefly
// hold another test's `O_CLOEXEC` `flock` descriptor across `close -> open`.
static SPAWN_GUARD: Mutex<()> = Mutex::new(());

fn no_prealloc_opts() -> EngineOptions {
    EngineOptions {
        preallocate_pages: 0,
        ..EngineOptions::default()
    }
}

#[test]
#[ignore = "subprocess helper run with RLIMIT_FSIZE=8192"]
fn efbig_child_probe() {
    let Ok(mode) = std::env::var("CHRONODB_EFBIG_MODE") else {
        return;
    };
    let path = std::path::PathBuf::from(std::env::var("CHRONODB_EFBIG_PATH").unwrap());
    let writer_opts = WriterOptions {
        write_batch_pages: 1,
        ..WriterOptions::default()
    };
    if mode == "writer" {
        let (db, _sb) = DbFile::create(
            &path,
            &CreateOptions {
                preallocate_pages: 0,
                strict_direct_io: false,
            },
        )
        .unwrap();
        let mut w = PageWriter::create_for(db, writer_opts).unwrap();
        let big = vec![0x33u8; 9_000];
        let err = w
            .append_located(StagedRecord::new(E, 100, &big))
            .unwrap_err();
        assert!(
            matches!(err, ChronoError::Io(_)),
            "expected EFBIG, got {err:?}"
        );
        // Second append must fail cleanly (poisoned), never reusing LSN 1 or panicking OOB.
        let err2 = w
            .append_located(StagedRecord::new(E, 200, b"after"))
            .unwrap_err();
        assert!(err2.to_string().contains("poisoned"), "unexpected: {err2}");
    } else if mode == "engine" {
        let opts = EngineOptions {
            preallocate_pages: 0,
            channel: ChannelOptions {
                writer: writer_opts,
                ..ChannelOptions::default()
            },
            ..EngineOptions::default()
        };
        let engine = Engine::create(&path, opts).unwrap();
        let big = vec![0x44u8; 9_000];
        assert!(engine.append_at(E, 100, &big).is_err());
        assert_eq!(engine.committed_lsn(), 0);
        assert_eq!(engine.index().entry_count(), 0);
        assert!(engine.get_latest(E).unwrap().is_none());
        let _ = engine.close(false);
    }
}

#[test]
fn efbig_poisons_writer_and_keeps_committed_lsn_consistent_with_index() {
    let _g = SPAWN_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    for mode in ["writer", "engine"] {
        let path = dir.path().join(format!("efbig-{mode}.cdb"));
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "efbig_child_probe", "--ignored", "--nocapture"])
            .env("CHRONODB_EFBIG_MODE", mode)
            .env("CHRONODB_EFBIG_PATH", &path);
        // Cap file size to 8192 bytes (superblock + page 1); page 2 hits EFBIG.
        unsafe {
            cmd.pre_exec(|| {
                let lim = libc::rlimit {
                    rlim_cur: 8192,
                    rlim_max: 8192,
                };
                if libc::setrlimit(libc::RLIMIT_FSIZE, &lim) != 0 {
                    return Err(io::Error::last_os_error());
                }
                // Ignore SIGXFSZ so write(2) returns EFBIG instead of killing child.
                libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
                Ok(())
            });
        }
        let out = cmd.output().expect("spawn efbig child");
        assert!(
            out.status.success(),
            "mode={mode} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn strict_direct_io_is_enforced_on_reopen_and_recover() {
    let _g = SPAWN_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("direct.cdb");
    let opts = EngineOptions {
        preallocate_pages: 0,
        strict_direct_io: true,
        ..EngineOptions::default()
    };
    let engine = match Engine::create(&path, opts) {
        Ok(e) => e,
        Err(ChronoError::Io(e)) if e.raw_os_error() == Some(libc::EINVAL) => {
            // Filesystem (e.g. certain tmpfs configs) does not support O_DIRECT.
            return;
        }
        Err(e) => panic!("unexpected create error: {e:?}"),
    };
    engine.append_at(E, 1_000, b"direct-data").unwrap();
    engine.close(true).unwrap();

    // DbFile::open must automatically enforce O_DIRECT when superblock flag is set.
    let (db, sb) = DbFile::open(&path).unwrap();
    assert!(sb.strict_direct_io());
    assert!(
        db.is_direct_io(),
        "superblock strict_direct_io must be enforced"
    );
    drop(db);

    // Engine::open with default opts (strict_direct_io: false) must still succeed with O_DIRECT.
    let engine = Engine::open(&path, EngineOptions::default()).unwrap();
    assert_eq!(
        engine.get_latest(E).unwrap().unwrap().payload(),
        b"direct-data"
    );
    engine.close(true).unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_chronoctl"))
        .args(["recover", path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "chronoctl recover failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn cli_handles_sigpipe_overflow_unknown_flags_and_help() {
    let _g = SPAWN_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cli.cdb");
    let engine = Engine::create(&path, no_prealloc_opts()).unwrap();
    for i in 0..20u64 {
        engine.append_at(E, 1_000 + i, b"row").unwrap();
    }
    engine.close(true).unwrap();
    let file = path.to_str().unwrap();

    // Unknown flags must exit 2 across inspect/recover/tail/verify.
    for args in [
        vec!["inspect", file, "--nonexistent-flag"],
        vec!["recover", file, "--nonexistent-flag"],
        vec!["tail", file, "5", "--nonexistent-flag"],
        vec!["verify", file, "--nonexistent-flag"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_chronoctl"))
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "args={args:?}");
    }

    // Year 3000 overflow must exit 2 (never panic or silently wrap).
    let out = Command::new(env!("CARGO_BIN_EXE_chronoctl"))
        .args([
            "query",
            file,
            "--id",
            "1",
            "--as-of",
            "3000-01-01T00:00:00Z",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&out.stderr).contains("panicked"));

    // Closed stdout (SIGPIPE / BrokenPipe) must exit 0 with empty stderr.
    let mut child = Command::new(env!("CARGO_BIN_EXE_chronoctl"))
        .args(["tail", file, "20"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "chronoctl SIGPIPE stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stderr.is_empty());

    // chronodb --help / -h / bench --help / readbench --help exit 0.
    for args in [
        vec!["--help"],
        vec!["-h"],
        vec!["bench", "--help"],
        vec!["readbench", "--help"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_chronodb"))
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "chronodb {args:?} stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // chronodb bench SIGPIPE exits 0 cleanly without panicking.
    let bench_file = dir.path().join("sigpipe_bench.cdb");
    let mut child = Command::new(env!("CARGO_BIN_EXE_chronodb"))
        .args([
            "bench",
            "--file",
            bench_file.to_str().unwrap(),
            "--records",
            "5",
            "--payload",
            "16",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "chronodb SIGPIPE stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stderr.is_empty());
}
