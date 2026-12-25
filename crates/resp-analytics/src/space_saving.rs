use std::collections::HashMap;
use std::hash::Hash;

/// Statistics tracked for a single Space-Saving entry.
#[derive(Debug, Clone)]
pub struct SpaceSavingEntry<K> {
    pub key: K,
    pub count: u64,
    /// Upper bound on count overestimation introduced by eviction.
    pub error: u64,
    pub total_bytes: u64,
    pub total_latency_us: u64,
    pub errors: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

/// Bounded-memory Space-Saving Top-K frequency tracker (Metwally et al.).
///
/// Guarantees `self.len() <= self.capacity` regardless of stream cardinality,
/// preventing OOM under millions of random/high-cardinality Redis keys.
#[derive(Debug, Clone)]
pub struct SpaceSaving<K> {
    capacity: usize,
    entries: HashMap<K, SpaceSavingEntry<K>>,
}

impl<K: Eq + Hash + Clone> SpaceSaving<K> {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            entries: HashMap::with_capacity(cap.min(1024)),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Observe one occurrence of `key` along with payload bytes, latency, and error flag.
    pub fn observe(&mut self, key: K, bytes: u64, latency_us: u64, is_error: bool) {
        self.observe_with_cache(key, bytes, latency_us, is_error, None);
    }

    /// Observe one occurrence of `key` including optional cache hit/miss classification.
    pub fn observe_with_cache(
        &mut self,
        key: K,
        bytes: u64,
        latency_us: u64,
        is_error: bool,
        cache_hit: Option<bool>,
    ) {
        let hit_inc = u64::from(cache_hit == Some(true));
        let miss_inc = u64::from(cache_hit == Some(false));

        if let Some(entry) = self.entries.get_mut(&key) {
            entry.count = entry.count.saturating_add(1);
            entry.total_bytes = entry.total_bytes.saturating_add(bytes);
            entry.total_latency_us = entry.total_latency_us.saturating_add(latency_us);
            if is_error {
                entry.errors = entry.errors.saturating_add(1);
            }
            entry.cache_hits = entry.cache_hits.saturating_add(hit_inc);
            entry.cache_misses = entry.cache_misses.saturating_add(miss_inc);
            return;
        }

        if self.entries.len() < self.capacity {
            self.entries.insert(
                key.clone(),
                SpaceSavingEntry {
                    key,
                    count: 1,
                    error: 0,
                    total_bytes: bytes,
                    total_latency_us: latency_us,
                    errors: u64::from(is_error),
                    cache_hits: hit_inc,
                    cache_misses: miss_inc,
                },
            );
            return;
        }

        // Evict the entry with the lowest count (tie-breaking on highest error).
        let victim_key = self
            .entries
            .values()
            .min_by(|a, b| a.count.cmp(&b.count).then_with(|| b.error.cmp(&a.error)))
            .map(|e| e.key.clone());

        if let Some(vk) = victim_key
            && let Some(victim) = self.entries.remove(&vk)
        {
            let min_count = victim.count;
            self.entries.insert(
                key.clone(),
                SpaceSavingEntry {
                    key,
                    count: min_count.saturating_add(1),
                    error: min_count,
                    total_bytes: bytes,
                    total_latency_us: latency_us,
                    errors: u64::from(is_error),
                    cache_hits: hit_inc,
                    cache_misses: miss_inc,
                },
            );
        }
    }

    /// Return the top `limit` entries sorted by descending count.
    pub fn top_k(&self, limit: usize) -> Vec<SpaceSavingEntry<K>> {
        let mut items: Vec<_> = self.entries.values().cloned().collect();
        items.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.error.cmp(&b.error))
                .then_with(|| b.total_bytes.cmp(&a.total_bytes))
        });
        items.truncate(limit);
        items
    }
}
