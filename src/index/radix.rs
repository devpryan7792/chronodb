//! Sharded concurrent hash index mapping `u128` entity ids to dense per-record
//! index entries (kept under the type name [`SparseIndexEntry`] for API stability).
//!
//! Structure:
//! * a SplitMix64 mix of the `u128` key selects one of 256 shards, each an
//!   [`RwLock`]-protected `HashMap<u128, Vec<SparseIndexEntry>>` — sequential
//!   integers and UUIDv7 keys spread uniformly across shards with O(1) lookup
//!   and compact per-entity memory overhead (no uncompressed multi-level trie);
//! * entry lists are appended in LSN order and the engine's strictly monotonic
//!   timestamp discipline keeps them ordered by `timestamp_ns`, so as-of
//!   resolution is a `partition_point` binary search.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;

/// Shard count (power of two for fast masking).
const SHARDS: usize = 256;

/// One record's position, keyed by its timestamp (SPEC §3.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SparseIndexEntry {
    /// Record timestamp in nanoseconds (the ordering key).
    pub timestamp_ns: u64,
    /// Globally contiguous log sequence number.
    pub lsn: u64,
    /// Absolute byte offset of the record header in the database file.
    pub file_offset: u64,
}

/// Per-shard map from entity id to timestamp-sorted index entries.
type ShardMap = HashMap<u128, Vec<SparseIndexEntry>>;

/// Concurrent sparse index: `entity_id -> [SparseIndexEntry]`.
pub struct EntityIndex {
    shards: Box<[RwLock<ShardMap>]>,
    /// Distinct entities holding at least one entry.
    entities: AtomicU64,
    /// Total entries across all entities.
    entries: AtomicU64,
}

impl EntityIndex {
    pub fn new() -> Self {
        let shards = (0..SHARDS)
            .map(|_| RwLock::new(HashMap::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            entities: AtomicU64::new(0),
            entries: AtomicU64::new(0),
        }
    }

    /// Mixes all 128 bits of `entity_id` (SplitMix64 finalizer) so sequential
    /// integer IDs and UUIDv7 keys distribute uniformly across all 256 shards.
    #[inline]
    fn shard_of(entity_id: u128) -> usize {
        let mut x = (entity_id as u64) ^ ((entity_id >> 64) as u64).rotate_left(31);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 31;
        (x as usize) & (SHARDS - 1)
    }

    /// Appends `entry` to `entity_id`'s list. Entries must arrive in
    /// ascending timestamp order (the engine's monotonic clock guarantees
    /// it); the writer thread is the only caller in production.
    pub fn insert(&self, entity_id: u128, entry: SparseIndexEntry) {
        let shard = Self::shard_of(entity_id);
        let mut map = self.shards[shard].write();
        match map.get_mut(&entity_id) {
            Some(v) => {
                debug_assert!(
                    v.last()
                        .map_or(true, |e| e.timestamp_ns <= entry.timestamp_ns),
                    "index entries must be inserted in ascending timestamp order"
                );
                v.push(entry);
            }
            None => {
                map.insert(entity_id, vec![entry]);
                self.entities.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.entries.fetch_add(1, Ordering::Relaxed);
    }

    /// Runs `f` over `entity_id`'s entries (ascending by timestamp) while
    /// holding the shard's read lock, or over `None` when the entity is
    /// unknown. Keeping the lock inside the closure keeps entry references
    /// from escaping the critical section.
    pub fn lookup<R>(
        &self,
        entity_id: u128,
        f: impl FnOnce(Option<&[SparseIndexEntry]>) -> R,
    ) -> R {
        let shard = Self::shard_of(entity_id);
        let map = self.shards[shard].read();
        f(map.get(&entity_id).map(Vec::as_slice))
    }

    /// Distinct indexed entities.
    pub fn entity_count(&self) -> u64 {
        self.entities.load(Ordering::Relaxed)
    }

    /// Total indexed entries.
    pub fn entry_count(&self) -> u64 {
        self.entries.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count() == 0
    }
}

impl Default for EntityIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for EntityIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityIndex")
            .field("entities", &self.entity_count())
            .field("entries", &self.entry_count())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(ts: u64, lsn: u64, offset: u64) -> SparseIndexEntry {
        SparseIndexEntry {
            timestamp_ns: ts,
            lsn,
            file_offset: offset,
        }
    }

    /// Deterministic 128-bit pseudo-random keys.
    fn key(i: u64) -> u128 {
        let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD6E8_FEB8_6659_FD93;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let y = x.wrapping_mul(0xFF51_AFD7_ED55_8CCD).rotate_left(31);
        ((x as u128) << 64) | y as u128
    }

    #[test]
    fn insert_lookup_roundtrip() {
        let idx = EntityIndex::new();
        assert!(idx.is_empty());
        for i in 0..512u64 {
            idx.insert(key(i), entry(1000 + i, i + 1, i * 4096));
        }
        assert_eq!(idx.entity_count(), 512);
        assert_eq!(idx.entry_count(), 512);
        for i in 0..512u64 {
            let found = idx.lookup(key(i), |e| e.map(|e| e.to_vec()));
            assert_eq!(found, Some(vec![entry(1000 + i, i + 1, i * 4096)]));
        }
        // Unknown keys are cleanly absent.
        assert_eq!(idx.lookup(key(9999), |e| e.map(<[_]>::len)), None);
    }

    #[test]
    fn entries_append_in_insertion_order() {
        let idx = EntityIndex::new();
        let k = key(7);
        for i in 0..5u64 {
            idx.insert(k, entry(100 * (i + 1), i + 1, 0));
        }
        let ts = idx.lookup(k, |e| {
            e.unwrap()
                .iter()
                .map(|x| x.timestamp_ns)
                .collect::<Vec<_>>()
        });
        assert_eq!(ts, vec![100, 200, 300, 400, 500]);
        assert_eq!(idx.entity_count(), 1);
        assert_eq!(idx.entry_count(), 5);
    }

    /// Sharded hash index handles 256 keys sharing a prefix without creating
    /// uncompressed trie nodes, keeping per-entity overhead compact.
    #[test]
    fn shared_prefix_keys_insert_and_lookup_cleanly() {
        let idx = EntityIndex::new();
        let base: u128 = 0x0100_0000_0000_0000_0000_0000_0000_0000;
        for last in 0..=255u64 {
            idx.insert(base | last as u128, entry(last, last + 1, last * 64));
        }
        assert_eq!(idx.entity_count(), 256);
        assert_eq!(idx.entry_count(), 256);
        for last in 0..=255u64 {
            idx.lookup(base | last as u128, |entries| {
                let slice = entries.expect("entity should exist");
                assert_eq!(slice.len(), 1);
                assert_eq!(slice[0].file_offset, last * 64);
            });
        }
    }

    #[test]
    fn sequential_and_uuidv7_ids_distribute_across_shards() {
        use std::collections::HashSet;
        let seq_shards: HashSet<usize> = (0u128..10_000).map(EntityIndex::shard_of).collect();
        assert!(
            seq_shards.len() > 240,
            "sequential IDs should spread across shards, got {}",
            seq_shards.len()
        );
        let uuid_base: u128 = 0x018f_2d8b_7b00_7c2a_0000_0000_0000_0000;
        let uuid_shards: HashSet<usize> = (0u128..10_000)
            .map(|i| EntityIndex::shard_of(uuid_base | i))
            .collect();
        assert!(
            uuid_shards.len() > 240,
            "UUIDv7 IDs should spread across shards, got {}",
            uuid_shards.len()
        );
    }

    #[test]
    fn keys_differing_only_in_top_byte_never_collide() {
        let idx = EntityIndex::new();
        let suffix: u128 = 0x0011_2233_4455_6677_8899_AABB_CCDD_EEFF;
        for top in 0u128..=255 {
            let k = (top << 120) | suffix;
            idx.insert(k, entry(top as u64, top as u64 + 1, top as u64 * 4096));
        }
        assert_eq!(idx.entity_count(), 256);
        for top in 0u128..=255 {
            let k = (top << 120) | suffix;
            assert_eq!(
                idx.lookup(k, |e| e.unwrap()[0].file_offset),
                top as u64 * 4096
            );
        }
    }

    #[test]
    fn shared_prefixes_do_not_collide() {
        let idx = EntityIndex::new();
        let a: u128 = 0xABCD_0000_0000_0000_0000_0000_0000_00F1;
        let b: u128 = 0xABCD_0000_0000_0000_0000_0000_0000_00F2;
        let c: u128 = 0xABCE_0000_0000_0000_0000_0000_0000_00F1;
        idx.insert(a, entry(1, 1, 10));
        idx.insert(b, entry(1, 2, 20));
        idx.insert(c, entry(1, 3, 30));
        assert_eq!(idx.lookup(a, |e| e.unwrap()[0].file_offset), 10);
        assert_eq!(idx.lookup(b, |e| e.unwrap()[0].file_offset), 20);
        assert_eq!(idx.lookup(c, |e| e.unwrap()[0].file_offset), 30);
        assert_eq!(idx.entity_count(), 3);
    }

    #[test]
    fn shards_are_independent() {
        let idx = EntityIndex::new();
        let k0: u128 = 0x00FF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF;
        let k1 = (1u128..1000)
            .find(|&k| EntityIndex::shard_of(k) != EntityIndex::shard_of(k0))
            .expect("distinct shard exists");
        assert_ne!(EntityIndex::shard_of(k0), EntityIndex::shard_of(k1));
        idx.insert(k0, entry(5, 1, 1));
        idx.insert(k1, entry(5, 2, 2));
        assert_eq!(idx.lookup(k0, |e| e.unwrap()[0].lsn), 1);
        assert_eq!(idx.lookup(k1, |e| e.unwrap()[0].lsn), 2);
    }

    #[test]
    fn concurrent_writers_and_readers() {
        let idx = EntityIndex::new();
        const WRITERS: u64 = 4;
        const PER_WRITER: u64 = 500;
        std::thread::scope(|s| {
            for w in 0..WRITERS {
                let idx = &idx;
                s.spawn(move || {
                    for i in 0..PER_WRITER {
                        let k = key(w * PER_WRITER + i);
                        idx.insert(k, entry(i + 1, i + 1, i));
                        // Readers must never observe a torn list.
                        idx.lookup(k, |e| {
                            let es = e.expect("just inserted");
                            assert!(es.last().is_some_and(|x| x.timestamp_ns == i + 1));
                        });
                    }
                });
            }
            for _ in 0..4 {
                let idx = &idx;
                s.spawn(move || {
                    for i in 0..2000u64 {
                        let k = key(i % (WRITERS * PER_WRITER));
                        idx.lookup(k, |e| {
                            if let Some(es) = e {
                                assert!(es
                                    .windows(2)
                                    .all(|w| w[0].timestamp_ns <= w[1].timestamp_ns));
                            }
                        });
                    }
                });
            }
        });
        assert_eq!(idx.entity_count(), WRITERS * PER_WRITER);
        assert_eq!(idx.entry_count(), WRITERS * PER_WRITER);
    }
}
