use std::{
    borrow::Borrow,
    collections::{HashMap, VecDeque, hash_map},
    hash::{BuildHasherDefault, Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
};

use parking_lot::RwLock;

const MAX_FREQ: u8 = 3;
const SMALL_QUEUE_PERCENT: u64 = 10;
const MIN_GHOST_ENTRIES: usize = 16;
const MAX_GHOST_ENTRIES: usize = 16_384;

#[derive(Default)]
pub(crate) struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        debug_assert_eq!(bytes.len(), 8, "IdentityHasher expects a prehashed u64");
        let mut buf = [0u8; 8];
        let len = bytes.len().min(8);
        buf[..len].copy_from_slice(&bytes[..len]);
        self.0 = u64::from_ne_bytes(buf);
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

pub(crate) type IdentityBuildHasher = BuildHasherDefault<IdentityHasher>;

#[derive(Debug, Clone, Copy)]
pub(crate) struct MemoryStats {
    pub(crate) bytes: u64,
    pub(crate) limit_bytes: u64,
    pub(crate) entries: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct InsertMeta {
    pub(crate) hash64: u64,
    pub(crate) hash128: [u64; 2],
    pub(crate) weight: u64,
    pub(crate) disk_eligible: bool,
}

#[derive(Debug)]
pub(crate) struct Evicted<K, V> {
    pub(crate) key: K,
    pub(crate) hash128: [u64; 2],
    pub(crate) value: Arc<V>,
    pub(crate) disk_eligible: bool,
    pub(crate) from_main: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueKind {
    Small,
    Main,
}

struct Entry<V> {
    value: Arc<V>,
    weight: u64,
    hash64: u64,
    hash128: [u64; 2],
    freq: AtomicU8,
    queue: QueueKind,
    disk_eligible: bool,
    generation: u64,
}

struct GhostQueue {
    next_seq: u64,
    map: HashMap<u64, u64, IdentityBuildHasher>,
    order: VecDeque<(u64, u64)>,
}

impl GhostQueue {
    fn new() -> Self {
        Self {
            next_seq: 0,
            map: HashMap::with_hasher(IdentityBuildHasher::default()),
            order: VecDeque::new(),
        }
    }

    fn insert(&mut self, hash: u64, cap: usize) {
        if cap == 0 || self.map.contains_key(&hash) {
            return;
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.map.insert(hash, seq);
        self.order.push_back((hash, seq));
        while self.map.len() > cap {
            let Some((oldest, oldest_seq)) = self.order.pop_front() else {
                break;
            };
            if self.map.get(&oldest) == Some(&oldest_seq) {
                self.map.remove(&oldest);
            }
        }
        if self.order.len() > cap.saturating_mul(2) {
            self.order.retain(|(h, s)| self.map.get(h) == Some(s));
        }
    }

    fn remove(&mut self, hash: u64) -> bool {
        self.map.remove(&hash).is_some()
    }

    #[cfg(test)]
    fn clear(&mut self) {
        self.map.clear();
        self.order.clear();
    }
}

struct Shard<K, V> {
    capacity: u64,
    small_capacity: u64,
    small_bytes: u64,
    main_bytes: u64,
    next_generation: u64,
    map: HashMap<Arc<K>, Entry<V>>,
    small: VecDeque<(Arc<K>, u64)>,
    main: VecDeque<(Arc<K>, u64)>,
    ghost: GhostQueue,
}

impl<K, V> Shard<K, V>
where
    K: Clone + Eq + Hash,
{
    fn new(capacity: u64) -> Self {
        let small_capacity = ((capacity * SMALL_QUEUE_PERCENT) / 100).max(1);
        Self {
            capacity,
            small_capacity,
            small_bytes: 0,
            main_bytes: 0,
            next_generation: 0,
            map: HashMap::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: GhostQueue::new(),
        }
    }

    fn total_bytes(&self) -> u64 {
        self.small_bytes + self.main_bytes
    }

    fn subtract_queue_bytes(&mut self, queue: QueueKind, weight: u64) {
        match queue {
            QueueKind::Small => self.small_bytes -= weight,
            QueueKind::Main => self.main_bytes -= weight,
        }
    }

    fn evict_one_from_small(&mut self, evicted: &mut Vec<Evicted<K, V>>) {
        while let Some((key_arc, generation)) = self.small.pop_front() {
            let hash_map::Entry::Occupied(mut occupied) = self.map.entry(key_arc) else {
                continue;
            };
            let entry = occupied.get_mut();
            if entry.generation != generation || entry.queue != QueueKind::Small {
                continue;
            }
            if entry.freq.load(Ordering::Relaxed) > 0 {
                let weight = entry.weight;
                entry.freq.store(0, Ordering::Relaxed);
                entry.queue = QueueKind::Main;
                self.small_bytes -= weight;
                self.main_bytes += weight;
                self.main
                    .push_back((Arc::clone(occupied.key()), generation));
                return;
            }
            let (key_arc, entry) = occupied.remove_entry();
            self.small_bytes -= entry.weight;
            let ghost_cap = self.map.len().clamp(MIN_GHOST_ENTRIES, MAX_GHOST_ENTRIES);
            self.ghost.insert(entry.hash64, ghost_cap);
            evicted.push(Evicted {
                key: Arc::unwrap_or_clone(key_arc),
                hash128: entry.hash128,
                value: entry.value,
                disk_eligible: entry.disk_eligible,
                from_main: false,
            });
            return;
        }
    }

    fn evict_one_from_main(&mut self, evicted: &mut Vec<Evicted<K, V>>) {
        while let Some((key_arc, generation)) = self.main.pop_front() {
            let hash_map::Entry::Occupied(occupied) = self.map.entry(key_arc) else {
                continue;
            };
            let entry = occupied.get();
            if entry.generation != generation || entry.queue != QueueKind::Main {
                continue;
            }
            let freq = entry.freq.load(Ordering::Relaxed);
            if freq > 0 {
                entry.freq.store(freq - 1, Ordering::Relaxed);
                self.main
                    .push_back((Arc::clone(occupied.key()), generation));
                continue;
            }
            let (key_arc, entry) = occupied.remove_entry();
            self.main_bytes -= entry.weight;
            evicted.push(Evicted {
                key: Arc::unwrap_or_clone(key_arc),
                hash128: entry.hash128,
                value: entry.value,
                disk_eligible: entry.disk_eligible,
                from_main: true,
            });
            return;
        }
    }

    fn insert(
        &mut self,
        key_arc: Arc<K>,
        value: Arc<V>,
        meta: InsertMeta,
        evicted: &mut Vec<Evicted<K, V>>,
    ) -> Option<Arc<V>> {
        if meta.weight > self.capacity {
            return None;
        }

        let replaced = if let Some(old) = self.map.remove(key_arc.as_ref()) {
            self.subtract_queue_bytes(old.queue, old.weight);
            Some(old.value)
        } else {
            None
        };

        let target = if self.ghost.remove(meta.hash64) {
            QueueKind::Main
        } else {
            QueueKind::Small
        };

        while self.total_bytes() > self.capacity - meta.weight {
            if self.small_bytes >= self.small_capacity || self.main_bytes == 0 {
                if self.small.is_empty() {
                    self.evict_one_from_main(evicted);
                } else {
                    self.evict_one_from_small(evicted);
                }
            } else {
                self.evict_one_from_main(evicted);
            }
        }

        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        let weight = meta.weight;

        match target {
            QueueKind::Small => {
                self.small_bytes += weight;
                self.small.push_back((Arc::clone(&key_arc), generation));
            }
            QueueKind::Main => {
                self.main_bytes += weight;
                self.main.push_back((Arc::clone(&key_arc), generation));
            }
        }
        self.map.insert(
            key_arc,
            Entry {
                value,
                weight,
                hash64: meta.hash64,
                hash128: meta.hash128,
                freq: AtomicU8::new(0),
                queue: target,
                disk_eligible: meta.disk_eligible,
                generation,
            },
        );

        if self.small.len() + self.main.len() > self.map.len().saturating_mul(2).max(64) {
            self.small.retain(|(k, g)| {
                self.map
                    .get(k)
                    .is_some_and(|e| e.generation == *g && e.queue == QueueKind::Small)
            });
            self.main.retain(|(k, g)| {
                self.map
                    .get(k)
                    .is_some_and(|e| e.generation == *g && e.queue == QueueKind::Main)
            });
        }

        replaced
    }

    #[cfg(test)]
    fn evict_all(&mut self, evicted: &mut Vec<Evicted<K, V>>) {
        for (key_arc, entry) in self.map.drain() {
            evicted.push(Evicted {
                key: Arc::unwrap_or_clone(key_arc),
                hash128: entry.hash128,
                value: entry.value,
                disk_eligible: entry.disk_eligible,
                from_main: entry.queue == QueueKind::Main,
            });
        }
        self.small.clear();
        self.main.clear();
        self.ghost.clear();
        self.small_bytes = 0;
        self.main_bytes = 0;
    }
}

struct ShardSlot<K, V> {
    shard: RwLock<Shard<K, V>>,
    bytes: AtomicU64,
    entries: AtomicU64,
}

pub(crate) struct MemoryCache<K, V> {
    shards: Box<[ShardSlot<K, V>]>,
    shard_mask: usize,
    limit_bytes: u64,
}

impl<K, V> MemoryCache<K, V>
where
    K: Clone + Eq + Hash,
{
    pub(crate) fn new(capacity_bytes: u64, target_shard_bytes: u64, max_shards: usize) -> Self {
        let shard_count = adaptive_shard_count(capacity_bytes, target_shard_bytes, max_shards);
        let base = capacity_bytes / shard_count as u64;
        let remainder = capacity_bytes % shard_count as u64;
        let shards = (0..shard_count)
            .map(|idx| {
                let cap = base + u64::from((idx as u64) < remainder);
                ShardSlot {
                    shard: RwLock::new(Shard::new(cap)),
                    bytes: AtomicU64::new(0),
                    entries: AtomicU64::new(0),
                }
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            shard_mask: shard_count - 1,
            limit_bytes: capacity_bytes,
        }
    }

    fn shard_index(&self, hash64: u64) -> usize {
        // Use high bits for shard selection to stay orthogonal to GhostQueue's low-bit probe.
        ((hash64 >> 32) as usize) & self.shard_mask
    }

    pub(crate) fn get<Q>(&self, key: &Q, hash64: u64) -> Option<Arc<V>>
    where
        Arc<K>: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let shard = self.shards[self.shard_index(hash64)].shard.read();
        let entry = shard.map.get(key)?;
        if entry.freq.load(Ordering::Relaxed) < MAX_FREQ {
            let _ = entry
                .freq
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |freq| {
                    (freq < MAX_FREQ).then_some(freq + 1)
                });
        }
        Some(Arc::clone(&entry.value))
    }

    pub(crate) fn insert(
        &self,
        key: impl Into<Arc<K>>,
        value: Arc<V>,
        meta: InsertMeta,
    ) -> Vec<Evicted<K, V>> {
        let mut evicted = Vec::new();
        let slot = &self.shards[self.shard_index(meta.hash64)];
        let replaced = {
            let mut shard = slot.shard.write();
            let replaced = shard.insert(key.into(), value, meta, &mut evicted);
            slot.bytes.store(shard.total_bytes(), Ordering::Relaxed);
            slot.entries
                .store(shard.map.len() as u64, Ordering::Relaxed);
            replaced
        };
        drop(replaced);
        evicted
    }

    pub(crate) fn stats(&self) -> MemoryStats {
        let mut bytes = 0u64;
        let mut entries = 0u64;
        for slot in &self.shards {
            bytes += slot.bytes.load(Ordering::Relaxed);
            entries += slot.entries.load(Ordering::Relaxed);
        }
        MemoryStats {
            bytes,
            limit_bytes: self.limit_bytes,
            entries,
        }
    }

    #[cfg(test)]
    pub(crate) fn evict_all(&self) -> Vec<Evicted<K, V>> {
        let mut evicted = Vec::new();
        for slot in &self.shards {
            let mut shard = slot.shard.write();
            shard.evict_all(&mut evicted);
            slot.bytes.store(0, Ordering::Relaxed);
            slot.entries.store(0, Ordering::Relaxed);
        }
        evicted
    }
}

fn adaptive_shard_count(capacity_bytes: u64, target_shard_bytes: u64, max_shards: usize) -> usize {
    if capacity_bytes == 0 || target_shard_bytes == 0 || max_shards <= 1 {
        return 1;
    }
    let raw = (capacity_bytes / target_shard_bytes).clamp(1, max_shards as u64) as usize;
    1usize << raw.ilog2()
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, VecDeque},
        sync::Arc,
    };

    use proptest::{arbitrary::any, collection, prop_assert, prop_assert_eq, proptest};

    use super::{GhostQueue, InsertMeta, MemoryCache, adaptive_shard_count};

    fn meta(key: u64, weight: u64) -> InsertMeta {
        let hash64 = xxhash_rust::xxh3::xxh3_64(&key.to_le_bytes());
        let hash128 = xxhash_rust::xxh3::xxh3_128(&key.to_le_bytes());
        InsertMeta {
            hash64,
            hash128: [hash128 as u64, (hash128 >> 64) as u64],
            weight,
            disk_eligible: true,
        }
    }

    #[test]
    fn scan_resistance_protects_hot_entries_from_cold_burst() {
        // Single shard of 1000 bytes: small = 100 bytes, main = 900 bytes.
        let cache: MemoryCache<u64, u64> = MemoryCache::new(1000, 1000, 1);

        for key in 1..=5 {
            let m = meta(key, 100);
            cache.insert(key, Arc::new(key), m);
            assert_eq!(cache.get(&key, m.hash64).as_deref(), Some(&key));
            assert_eq!(cache.get(&key, m.hash64).as_deref(), Some(&key));
        }

        for key in 100..150 {
            cache.insert(key, Arc::new(key), meta(key, 100));
        }

        for key in 1..=5 {
            assert_eq!(
                cache.get(&key, meta(key, 100).hash64).as_deref(),
                Some(&key),
                "hot key {key} should survive cold scan"
            );
        }
        assert!(cache.stats().bytes <= 1000);
    }

    #[test]
    fn ghost_hit_promotes_returning_entry_directly_to_main() {
        let cache: MemoryCache<u64, u64> = MemoryCache::new(1000, 1000, 1);

        for key in 1..=10 {
            assert!(
                cache
                    .insert(key, Arc::new(key * 10), meta(key, 100))
                    .is_empty()
            );
        }
        let evicted = cache.insert(11, Arc::new(110), meta(11, 100));
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, 1);
        assert!(!evicted[0].from_main);

        cache.insert(1, Arc::new(10), meta(1, 100));
        for cold in 12..40 {
            cache.insert(cold, Arc::new(cold), meta(cold, 100));
        }
        assert_eq!(cache.get(&1, meta(1, 100).hash64).as_deref(), Some(&10));
    }

    #[test]
    fn evicted_from_main_distinguishes_small_and_main_queues() {
        let cache: MemoryCache<u64, u64> = MemoryCache::new(200, 200, 1);

        let m1 = meta(1, 100);
        cache.insert(1, Arc::new(1), m1);
        assert_eq!(cache.get(&1, m1.hash64).as_deref(), Some(&1));
        cache.insert(2, Arc::new(2), meta(2, 100));

        // Key 1 promotes to main; unaccessed key 2 is evicted from small into ghost.
        let evicted = cache.insert(3, Arc::new(3), meta(3, 100));
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, 2);
        assert!(!evicted[0].from_main);

        // Key 2 returns via ghost directly into main; key 3 is evicted from small.
        let evicted = cache.insert(2, Arc::new(2), meta(2, 100));
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, 3);
        assert!(!evicted[0].from_main);

        // Full-capacity insert drains main, evicting both promoted key 1 and ghost-hit key 2.
        let evicted = cache.insert(4, Arc::new(4), meta(4, 200));
        let summary: Vec<(u64, bool)> = evicted.iter().map(|e| (e.key, e.from_main)).collect();
        assert_eq!(summary, vec![(1, true), (2, true)]);
    }

    proptest! {
        #[test]
        fn prop_adaptive_shard_count_invariants(
            capacity in any::<u64>(),
            target in any::<u64>(),
            max_shards in 0usize..=128,
        ) {
            let count = adaptive_shard_count(capacity, target, max_shards);
            prop_assert!(count.is_power_of_two());
            prop_assert!(count >= 1);
            prop_assert!(count <= max_shards.max(1));
            if capacity > 0 && target > 0 && max_shards > 1 {
                let raw = (capacity / target).clamp(1, max_shards as u64) as usize;
                prop_assert!(count <= raw);
                prop_assert!(count * 2 > raw);
            } else {
                prop_assert_eq!(count, 1);
            }
        }

        #[test]
        fn prop_ghost_queue_matches_fifo_set_model(
            cap in 0usize..=8,
            ops in collection::vec((any::<bool>(), 0u64..12), 1..250),
        ) {
            let mut ghost = GhostQueue::new();
            let mut model: VecDeque<u64> = VecDeque::new();

            for (is_remove, hash) in ops {
                if is_remove {
                    let expected = model
                        .iter()
                        .position(|h| *h == hash)
                        .map(|idx| model.remove(idx))
                        .is_some();
                    prop_assert_eq!(ghost.remove(hash), expected);
                } else {
                    ghost.insert(hash, cap);
                    if cap > 0 && !model.contains(&hash) {
                        model.push_back(hash);
                        if model.len() > cap {
                            model.pop_front();
                        }
                    }
                }
                prop_assert_eq!(ghost.map.len(), model.len());
                prop_assert!(ghost.order.len() <= cap.saturating_mul(2));
            }

            for h in 0..12u64 {
                prop_assert_eq!(ghost.remove(h), model.contains(&h));
            }
        }

        #[test]
        fn prop_memory_cache_invariants_and_value_consistency(
            ops in collection::vec((any::<bool>(), 0u64..32, 1u64..=160), 1..300),
        ) {
            const SHARD_CAP: u64 = 128;
            const CAP: u64 = SHARD_CAP * 4;
            let cache: MemoryCache<u64, u64> = MemoryCache::new(CAP, SHARD_CAP, 4);
            let mut latest = HashMap::<u64, u64>::new();
            let mut seq = 0u64;

            for (is_get, key, weight) in ops {
                let m = meta(key, weight);
                if is_get {
                    if let Some(val) = cache.get(&key, m.hash64) {
                        prop_assert_eq!(Some(*val), latest.get(&key).copied());
                    }
                } else {
                    seq += 1;
                    let before = cache.stats();
                    let evicted = cache.insert(key, Arc::new(seq), m);
                    if weight > SHARD_CAP {
                        prop_assert!(evicted.is_empty());
                        let after = cache.stats();
                        prop_assert_eq!(after.bytes, before.bytes);
                        prop_assert_eq!(after.entries, before.entries);
                    } else {
                        for item in &evicted {
                            prop_assert_eq!(Some(*item.value), latest.get(&item.key).copied());
                        }
                        latest.insert(key, seq);
                    }
                }

                prop_assert!(cache.stats().bytes <= CAP);
            }

            let mut shard_bytes = 0u64;
            let mut shard_entries = 0u64;
            for slot in &cache.shards {
                let shard = slot.shard.read();
                prop_assert!(shard.total_bytes() <= shard.capacity);
                prop_assert!(
                    shard.small.len() + shard.main.len()
                        <= shard.map.len().saturating_mul(2).max(64)
                );
                shard_bytes += shard.total_bytes();
                shard_entries += shard.map.len() as u64;
            }
            prop_assert_eq!(cache.stats().bytes, shard_bytes);
            prop_assert_eq!(cache.stats().entries, shard_entries);

            let drained = cache.evict_all();
            prop_assert_eq!(drained.len() as u64, shard_entries);
            for item in &drained {
                prop_assert_eq!(Some(*item.value), latest.get(&item.key).copied());
            }
            prop_assert_eq!(cache.stats().bytes, 0);
            prop_assert_eq!(cache.stats().entries, 0);
        }
    }
}
