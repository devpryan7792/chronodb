# ChronoDB: Embedded Append-Only Time-Travel Storage Engine
## Engineering Specification Document (v0.1.0)
**Target Architecture:** Linux (x86_64, aarch64), POSIX-compliant kernels  
**Primary Language:** Rust (MSRV 1.80+)  
**Storage Model:** Append-Only 4 KiB Pages + Memory-Mapped Read View + Dense In-Memory Sharded Radix Index  
**Status:** v0.1.0 Implemented (non-production foundation; see `README.md` FAQ)

---

## 1. Executive Summary & Problem Formulation

### 1.1 The Problem
Traditional relational databases (PostgreSQL, MySQL) and key-value stores (RocksDB, LevelDB) are optimized for in-place mutation or log-structured merge compaction where older versions of records are eventually discarded or garbage collected. When applications require strict point-in-time time-travel (e.g., financial audit trails, state-machine deterministic replays, AI agent execution history, or compliance logs):
1. **Compaction Destroys History:** Standard LSM-trees tombstone and compact away intermediate states.
2. **Slow Historical Queries:** Simulating time-travel via `valid_from` / `valid_to` SQL tables requires bloated B-Tree indices and expensive range scans with table locks.
3. **Heavy Footprint:** Systems like DuckDB or ClickHouse are analytical powerhouses but carry large dependencies, lack embeddable sub-millisecond point-write guarantees, and do not provide zero-copy memory-mapped point lookups.

### 1.2 The Solution: ChronoDB
`ChronoDB` is an embeddable, single-file, minimal-dependency (4 runtime crates), crash-resilient storage engine designed exclusively for append-only, immutable event logs and high-throughput time-travel queries. 

Key Architectural Highlights:
* **Zero Mutation:** Data pages are write-once, append-only.
* **Buffered or Direct I/O & Memory Mapping:** Writes default to buffered `pwrite64` + `fdatasync` (`EngineOptions::strict_direct_io: false`) and can opt into `libc::O_DIRECT` (4 KiB-aligned buffers); reads utilize memory-mapped (`mmap`) regions and a dense in-memory radix index for sub-microsecond `AS OF` point queries.
* **Torn-Write Resilience:** Every 4096-byte page boundary is guarded by CRC32-C checksums and monotonic epoch sequence numbers inspired by TigerBeetle.
* **Zero-Copy Traversal:** Query results point directly to memory-mapped slices without buffer allocations.

```
                           +------------------------+
                           |    Client API / SDK    |
                           +-----------+------------+
                                       |
                   +-------------------+-------------------+
                   | (Write Path: Append)                  | (Read Path: AS OF)
                   v                                       v
        +----------------------+               +-----------------------+
        |  Lock-Free Ring      |               |  Time-Travel Query    |
        |  Buffer (Single W)   |               |  Engine (MVCC)        |
        +----------+-----------+               +-----------+-----------+
                   |                                       |
                   v                                       |
        +----------------------+                           |
        | Buffered / opt-in    |                           |
        | O_DIRECT Appender    |                           |
        | (4KB-aligned pages)  |                           |
        +----------+-----------+                           |
                   |                                       |
                   v (fdatasync / monotonic)               v (Binary Search)
    +--------------------------------------------------------------+
    |                     chronodb_data.cdb                        |
    |  +---------------------+-----------------------------------+ |
    |  | Superblock (4096 B) | Data Pages 1..N (Immutable 4 KiB) | |
    |  | (Magic, Ver, CRC)   | (Header 32 B + Records + Tail 0s) | |
    |  +---------------------+-----------------------------------+ |
    +--------------------------------------------------------------+
```

---

## 2. On-Disk Binary Format Specification

A ChronoDB database consists of a single contiguous file (`*.cdb`) composed of 4096-byte (4 KiB) aligned blocks.

### 2.1 File Layout Overview

> **Implementation note (v0.1.0):** On-disk `Index Chunk` and `Trailer Block` segments shown in §2.1 are not yet implemented; the file contains only the superblock (page 0) and contiguous 4 KiB record pages, and the in-memory index is dense (one `SparseIndexEntry` per record) and rebuilt by scanning from page 1 on every `open()`.
```
+-------------------------------------------------------------------------+
| Superblock (Page 0: Bytes 0 - 4095)                                     |
+-------------------------------------------------------------------------+
| Segment 0: WAL Record Pages (Pages 1 ... N)                             |
+-------------------------------------------------------------------------+
| Index Chunk 0: Sparse Time-Key Index (Pages N+1 ... M)                  |
+-------------------------------------------------------------------------+
| ... Segment K + Index Chunk K ...                                       |
+-------------------------------------------------------------------------+
| Trailer Block (Last 4096 bytes: Commit Checkpoint & Root Pointer)       |
+-------------------------------------------------------------------------+
```

### 2.2 Superblock Structure (Page 0)
Offset: `0x00000000`, Size: 4096 bytes (Little-Endian).

| Offset | Field | Type | Size | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0x00` | `magic` | `[u8; 8]` | 8 B | ASCII `"CHRONODB"` (`0x43 0x48 0x52 0x4F 0x4E 0x4F 0x44 0x42`) |
| `0x08` | `version` | `u32` | 4 B | File format version (current: `1`) |
| `0x0C` | `page_size` | `u32` | 4 B | Page size in bytes (fixed: `4096`) |
| `0x10` | `created_at` | `u64` | 8 B | Unix epoch nanoseconds of creation |
| `0x18` | `cluster_id` | `u128`| 16 B | Unique 128-bit DB identifier |
| `0x28` | `flags` | `u32` | 4 B | Bit 0: Strict Direct I/O (`O_DIRECT`, enforced on reopen); Bit 1: Compressed payloads (reserved, currently rejected by `Superblock::decode`; unknown bits rejected) |
| `0x2C` | `reserved` | `[u8; 4048]` | 4048 B | Zero-padded for future extensions |
| `0xFFC`| `checksum` | `u32` | 4 B | CRC32-C of bytes `0x00..0xFFB` |

### 2.3 Record Page Header (Every 4 KiB Block)
Every record data page starts with a 32-byte header:

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Page Epoch                           |
|                           (64-bit)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Previous Page LSN                      |
|                           (64-bit)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         Record Count          |           Flags               |
|           (16-bit)            |          (16-bit)             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      CRC32-C Page Checksum                    |
|                           (32-bit)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           Reserved                            |
|                           (32-bit)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                             Pad                               |
|                           (32-bit)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

Both `Reserved` (bytes `24..28`) and `Pad` (bytes `28..32`) are zero on write and verified zero on read.

### 2.4 Event Record Binary Layout
Within a page, events are serialized contiguously:

```rust
#[repr(C, packed)]
pub struct RecordHeader {
    pub lsn: u64,             // Log Sequence Number (globally monotonic)
    pub timestamp_ns: u64,    // Unix epoch nanoseconds
    pub entity_id: u128,      // 128-bit entity identifier (UUID / ID)
    pub payload_size: u32,    // Length of body in bytes
    pub schema_version: u16,  // Version of payload schema
    pub flags: u16,           // Bit 0: Tombstone / Deletion event
    pub record_crc: u32,      // CRC32-C of header + payload
}
```

---

## 3. Concurrency & Memory Architecture

### 3.1 Single-Writer Multi-Reader (SWMR) Model
* **The Writer:**
  * Only one operating system thread ever holds the write lease.
  * Producers serialize on `submit_lock` and push frames into a Single-Producer Single-Consumer (SPSC) ring buffer (2 MiB default, sized for full 1 MiB payloads + 48-byte frame overhead).
  * Batch commits: The writer groups pending records into 4 KiB buffers and flushes them to disk using `pwrite64` with `fdatasync` (or opt-in `libc::O_DIRECT` when `EngineOptions::strict_direct_io` is enabled).
* **The Readers:**
  * Non-blocking with respect to disk I/O; acquire sharded `parking_lot::RwLock` read guards over the in-memory index shard and `MmapManager` region list.
  * Readers access the file via read-only memory map (`mmap` with `MAP_SHARED`).
  * Readers never read past the atomic `committed_lsn` published by the writer.

### 3.2 Dense In-Memory Sharded Radix Index
To support sub-microsecond queries without scanning the disk file:
* A 256-shard concurrent radix trie (SplitMix64-hashed `u128` shard selection, traversing all 16 key bytes with fanout stages 4 → 16 → 48 → 256) maps `entity_id -> Vec<SparseIndexEntry>`. (The entry struct retains the name `SparseIndexEntry`, though the index is dense — one entry per record.)
* Each `SparseIndexEntry` contains:
  ```rust
  pub struct SparseIndexEntry {
      pub timestamp_ns: u64,
      pub lsn: u64,
      pub file_offset: u64,
  }
  ```
* Because entries for any given entity are ordered chronologically by design (starting from `timestamp_ns == 0` if desired; `u64::MAX` saturates the monotonic clock), `get_as_of` binary-searches for `timestamp_ns <= query_timestamp` and `scan_history` binary-searches both bounds of `[from_ns, to_ns]`.

---

## 4. Query Engine & Time-Travel API

### 4.1 Core Operations
```rust
pub trait ChronoEngine {
    /// Appends a new immutable event. Returns the assigned monotonic LSN.
    fn append(&self, entity_id: u128, payload: &[u8]) -> Result<u64>;

    /// Appends events in atomic chunks (bounded by `max_batch_records`, ack slab, and ring capacity).
    fn append_batch(&self, events: &[(u128, &[u8])]) -> Result<Vec<u64>>;

    /// Returns the exact state/record of an entity AS OF a given point in time.
    fn get_as_of(&self, entity_id: u128, timestamp_ns: u64) -> Result<Option<ReadRecord<'_>>>;

    /// Streams all events for an entity within a time window [from_ns, to_ns].
    fn scan_history(&self, entity_id: u128, from_ns: u64, to_ns: u64) -> Result<HistoryIter<'_>>;

    /// Returns the most recent record of an entity (including tombstones).
    fn get_latest(&self, entity_id: u128) -> Result<Option<ReadRecord<'_>>>;

    /// Flushes all staged pages to durable storage and returns the durable LSN.
    fn sync(&self) -> Result<u64>;
}
```

### 4.2 AS-OF Resolution Algorithm
1. Lookup `entity_id` in the Radix Index.
2. If absent, return `None`.
3. Perform binary search over `Vec<SparseIndexEntry>` for `timestamp <= query_timestamp`.
4. If index points to an exact record offset, dereference the memory-mapped pointer:
   * Verify `RecordHeader.record_crc == crc32c(slice)`.
   * If flag contains `TOMBSTONE`, return `None` (record was deleted prior to query time).
   * Return zero-copy `RecordRef { header, payload: &[u8] }`.

---

## 5. Crash-Consistency & Fault Tolerance Guarantees

### 5.1 The Torn-Write Threat
If power is severed while a 4096-byte page is being written to disk, flash memory / physical drives may only write 512 bytes or 2048 bytes, leaving the page in an inconsistent, torn state.

### 5.2 Recovery Protocol on Boot
When `Engine::open(path, opts)` is called, it runs strictly with `OpenOptions { repair: false }` so corrupt files fail closed without silent truncation. Pass `OpenOptions { repair: true }` (or run `chronoctl recover` / `chronoctl verify --repair`) to opt into tail truncation:
1. **Validate Superblock:** Check magic bytes `"CHRONODB"`, superblock CRC32-C, format version, page size, zeroed reserved region, and supported flags (`SB_FLAG_STRICT_DIRECT_IO` only; unknown/unimplemented flags fail with `CorruptSuperblock`). If `SB_FLAG_STRICT_DIRECT_IO` is set, `O_DIRECT` is enabled on the locked fd.
2. **Sequential Page Scan (validate-before-emit):**
   * Read Page Header at offset $P$, verify CRC32-C over the full 4096 bytes, reserved/pad words zero, `page_epoch == P`, `prev_page_lsn` continuity, contiguous LSNs, strictly increasing timestamps, record CRCs, zero tail, `record_count`, and `PAGE_FLAG_CLOSED`.
   * The entire page is validated before any record on it is emitted to the index visitor or report.
3. **Truncation of Incomplete/Corrupt Tail (opt-in `repair: true`):**
   * If a page fails validation or an in-flight spanning record is incomplete at EOF, truncate back to the first page of the damaged/incomplete record via `ftruncate` and update `free_tail_pages`.
   * `chronoctl recover` logs `RECOVER: Truncated N corrupt uncommitted bytes at file tail`.

---

## 6. CLI & Embedded Tooling (`chronoctl` and `chronodb`)

The repository includes `chronoctl` (inspection/verification/recovery) and `chronodb` (benchmark harnesses). Both reject unknown flags, handle `BrokenPipe` (`SIGPIPE`) by exiting `0`, and `chronoctl query` requires `0x` for non-UUID hex IDs, valid calendar dates, explicit timezones (`Z` or `±HH:MM`), and checked `u64` nanosecond bounds.

```bash
# Display storage engine statistics, total pages, and integrity status
chronoctl inspect path/to/database.cdb

# Query an entity at an exact historical timestamp (UUID, 0x-hex, or decimal ID)
chronoctl query path/to/database.cdb --id "018f2d8b-7b00-7c2a-96e0-7984f4f34f71" --as-of "2026-10-18T10:00:00Z"

# Print the most recent N records (default 10; --follow not yet implemented)
chronoctl tail path/to/database.cdb 20

# Verify CRC32-C checksum on every single page (strict by default; pass --repair to truncate)
chronoctl verify path/to/database.cdb

# Boot recovery path: validate, repair torn tail, rebuild index, resume, and close
chronoctl recover path/to/database.cdb

# Benchmark harnesses (--help / -h supported)
chronodb bench --file /tmp/bench.cdb --records 10000 --payload 128 --threads 1
chronodb readbench --help
```

---

## 7. Phased Implementation Roadmap

### Phase 1: On-Disk Format & Low-Level I/O (Days 1–4)
- [x] Implement `src/storage/page.rs`: `Superblock`, `PageHeader`, `RecordHeader` structs with zero-copy endianness conversions.
- [x] Implement CRC32-C hardware-accelerated checksum verification (via Intel SSE 4.2 / ARM NEON instructions).
  - SSE 4.2 runtime-dispatched on x86_64, slicing-by-8 software fallback elsewhere; ARM NEON intrinsic path still open.
- [x] Build `src/storage/file.rs`: File creation, pre-allocation via `posix_fallocate`, direct aligned buffer writer.

### Phase 2: Append-Only Write Path & SPSC Ring (Days 5–8)
- [x] Implement lock-free SPSC ring buffer for writer thread dispatch.
- [x] Implement 4096-byte page packer: pack variable-length records, split records across contiguous page boundaries if necessary.
- [x] Implement atomic `fsync` flush protocol and monotonic LSN counter.

### Phase 3: Memory-Mapped Read Path & Index (Days 9–12)
- [x] Implement `mmap` manager (`src/index/mmap.rs`) with automated remap on file expansion.
  - Append-only mapping regions with a bounded tail overlap: existing mappings are never moved or unmapped, so zero-copy slices stay valid; growth inside the slack window reuses the last region. Mapped slack past EOF is never readable (`slice` bounds by the observed file length).
- [x] Build in-memory Radix index (`src/index/radix.rs`).
  - 256 sharded `RwLock`-guarded adaptive radix nodes over `u128` keys (fanout stages 4 → 16 → 48 → 256); each leaf holds the entity's `Vec<SparseIndexEntry>` in ascending `(timestamp_ns, lsn)` order.
- [x] Implement binary search `get_as_of` and range-scan iterators.
  - `Engine::get_as_of` / `get_latest` / `scan_history` plus the `ChronoEngine` trait; queries gate on `committed_lsn` and verify the record CRC on dereference. Single-page payloads are zero-copy `Cow::Borrowed` slices into the mapping; page-spanning payloads are reassembled into `Cow::Owned` (page headers interrupt the byte stream on disk).

### Phase 4: Crash Recovery & Corruption Repair (Days 13–15)
- [x] Build startup recovery scanner: validation, tail truncation, and index reconstruction from disk.
  - `Engine::open`/`open_with` runs the validated scan (page CRC, epochs, LSN/timestamp continuity), cuts a torn or corrupt tail back to the last valid page boundary (`OpenOptions { repair }`), rebuilds the sparse index from the surviving records in one pass, and resumes the LSN counter, timestamp clock and publication cursors (`WriterResume` / `ChainState`). `OpenReport` reports records, pages, LSN/timestamp high-water marks and truncated bytes.
  - A trailing sub-page remnant (< 4096 bytes) is cut as part of the same repair; pre-allocated zero pages are left in place and reused.
- [x] Build `chronoctl` CLI utility for inspection and verification.
  - `inspect` / `verify [--repair]` / `tail` implemented; `query` resolves an entity as-of offline by scanning (the live in-process path is the Phase 3 index).
  - `recover <file>` exercises the boot path end to end (validate → truncate → index rebuild → resume → close) and prints the SPEC §5.2 recovery log line.
  - Integration coverage: `tests/recovery.rs` (clean/abandoned/torn/bit-flipped/partial-tail/spanning/tombstone/pre-allocated cases) and `tests/cli_recover.rs`.

### Phase 5: Verification & Adversarial Fuzzing (Days 16–18)
- [x] Build Power-Loss Simulator test harness: spawn writer, send `SIGKILL` or simulate torn-writes with randomized bit-flips, verify recovery never loses previously acknowledged transactions.
  - `tests/crash_recovery.rs`: a child process (`#[ignore]`d test helper re-exec'd with `--exact crash_child_writer --ignored`) appends under `PerBatch` durability and is `SIGKILL`ed mid-append — every acknowledged LSN must survive recovery byte-exact (*completeness*); a 120-case deterministic tail-damage loop then cuts the tail at a random offset, cuts page-aligned, or flips random bits past the superblock and asserts recovery yields a contiguous byte-exact prefix of acknowledged records (*soundness*), while superblock damage refuses to open and leaves the file untouched. Note: tests run on `tmpfs` (where `fdatasync` is a no-op); kernel `dm-log-writes`, coverage-guided fuzzing, and `cargo-miri` are not yet run in CI.
  - The fuzz loop found and fixed two real scanner bugs: in-flight spanning fragments were reported as completed records, and cutting a torn trailing record left a stale page high-water mark, so a resumed writer later failed the strict scan with a "non-zero page after a free page" hole. The scanner now reports completed records only and rolls the page cursor back to the damaged record's first fragment page.
- [x] Run benchmark suite comparing read latency against SQLite and DuckDB.
  - `chronodb readbench` builds a fresh dataset (default 200k records × 64 B over 1k entities, batches of 4096) and measures as-of point queries, latest lookups and per-entity history scans with per-call percentiles, emitting the dataset and the exact query sets as TSV plus a JSON summary. `bench/compare_read.py` replays those same query sets against SQLite (stdlib `sqlite3`, defaults and 256 MiB `mmap_size`) and DuckDB (isolated venv), see `bench/README.md` for methodology and caveats.
  - Results (release build, tmpfs, 200k records / 1k entities, 50k as-of queries, all 50k resolved with CRC-verified records): as-of p50/p99 **0.50 µs / 2.08 µs** (SQLite 6.28/18.78 µs, SQLite+mmap 5.16/15.44 µs, DuckDB 1.37/2.50 ms); latest p50 0.16 µs vs 5.11 µs / 4.61 µs / 1.14 ms; entity scan (200 records) p50 23.6 µs vs 241 µs / 131 µs / 1.19 ms. DuckDB's planner serves this workload with a sequential scan (verified with `EXPLAIN ANALYZE`; the ART index is only consulted for covered index lookups), so it is reported for completeness, not as a point-read baseline.

---

## 8. Verification & Test Plan

```rust
#[cfg(test)]
mod tests {
    // 1. Monotonicity Test
    #[test]
    fn test_monotonic_lsn_and_timestamp();

    // 2. Exact Time Travel Test
    #[test]
    fn test_point_in_time_query_accuracy() {
        // Append version 1 at T=100
        // Append version 2 at T=200
        // Assert as_of(T=150) == version 1
        // Assert as_of(T=250) == version 2
        // Assert as_of(T=50) == None
    }

    // 3. Torn Write Recovery Test
    #[test]
    fn test_torn_write_recovery_truncation() {
        // Write 10 valid pages
        // Append 1200 bytes of garbage (torn write)
        // Re-open DB
        // Assert exactly 10 pages recognized; DB operable without errors
    }
}
```
