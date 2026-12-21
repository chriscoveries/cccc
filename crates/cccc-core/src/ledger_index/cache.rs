use super::LedgerIndex;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

const DEFAULT_MAX_ENTRIES: usize = 32;
const DEFAULT_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;
const BUDGET_BYTES_ENV: &str = "CCCC_LEDGER_INDEX_BUDGET_BYTES";
const MAX_ENTRIES_ENV: &str = "CCCC_LEDGER_INDEX_MAX_ENTRIES";
const PROBE_ENV: &str = "CCCC_LEDGER_INDEX_PROBE";

struct CacheEntry {
    index: Arc<RwLock<LedgerIndex>>,
    source_bytes: u64,
    last_used: u64,
}

struct IndexCache {
    entries: HashMap<PathBuf, CacheEntry>,
    source_bytes: u64,
    clock: u64,
    max_entries: usize,
    max_source_bytes: u64,
    counters: Counters,
}

/// Process-lifetime counts for diagnostics; they never influence caching.
#[derive(Clone, Copy, Default)]
struct Counters {
    hits: u64,
    entries_created: u64,
    evictions: u64,
    invalidations: u64,
}

/// Completed full index builds, cold reads included. Counted outside the cache
/// lock because a build runs under the index lock only.
static INDEX_REBUILDS: AtomicU64 = AtomicU64::new(0);

/// A diagnostic view of the ledger index cache. Budget figures are the
/// eviction weights (the larger of source file bytes and the estimated event
/// memory), not measured process memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub entries: u64,
    pub budget_bytes: u64,
    pub budget_limit_bytes: u64,
    pub largest_budget_bytes: u64,
    pub pinned: u64,
    pub hits: u64,
    pub entries_created: u64,
    pub index_rebuilds: u64,
    pub evictions: u64,
    pub invalidations: u64,
    pub lookup_resets: u64,
}

fn parse_env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn parse_env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn probe_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var(PROBE_ENV)
            .ok()
            .map(|raw| {
                let value = raw.trim();
                !value.is_empty() && value != "0" && !value.eq_ignore_ascii_case("false")
            })
            .unwrap_or(false)
    })
}

fn emit_probe(event: &str, path: &Path, stats: Stats) {
    if !probe_enabled() {
        return;
    }
    eprintln!(
        "CCCC_LEDGER_INDEX_PROBE event={} path={} entries={} budget_bytes={} budget_limit_bytes={} largest_budget_bytes={} pinned={} hits={} entries_created={} index_rebuilds={} evictions={} invalidations={} lookup_resets={}",
        event,
        path.display(),
        stats.entries,
        stats.budget_bytes,
        stats.budget_limit_bytes,
        stats.largest_budget_bytes,
        stats.pinned,
        stats.hits,
        stats.entries_created,
        stats.index_rebuilds,
        stats.evictions,
        stats.invalidations,
        stats.lookup_resets,
    );
}

impl IndexCache {
    fn new(max_entries: usize, max_source_bytes: u64) -> Self {
        Self {
            entries: HashMap::new(),
            source_bytes: 0,
            clock: 0,
            max_entries: max_entries.max(1),
            max_source_bytes,
            counters: Counters::default(),
        }
    }

    fn from_env() -> Self {
        Self::new(
            parse_env_usize(MAX_ENTRIES_ENV, DEFAULT_MAX_ENTRIES),
            parse_env_u64(BUDGET_BYTES_ENV, DEFAULT_BUDGET_BYTES),
        )
    }

    fn stats(&self) -> Stats {
        Stats {
            entries: self.entries.len() as u64,
            budget_bytes: self.source_bytes,
            budget_limit_bytes: self.weight_limit(),
            largest_budget_bytes: self
                .entries
                .values()
                .map(|cached| cached.source_bytes)
                .max()
                .unwrap_or_default(),
            pinned: self
                .entries
                .values()
                .filter(|cached| Arc::strong_count(&cached.index) > 1)
                .count() as u64,
            hits: self.counters.hits,
            entries_created: self.counters.entries_created,
            index_rebuilds: INDEX_REBUILDS.load(Ordering::Relaxed),
            evictions: self.counters.evictions,
            invalidations: self.counters.invalidations,
            lookup_resets: super::lookup::resets(),
        }
    }

    fn entry(
        &mut self,
        path: &Path,
        source_bytes: u64,
    ) -> (Arc<RwLock<LedgerIndex>>, Vec<CacheEntry>) {
        self.clock = self.clock.wrapping_add(1);
        let index = if let Some(cached) = self.entries.get_mut(path) {
            let source_bytes = source_bytes.max(cached.source_bytes);
            self.source_bytes = self
                .source_bytes
                .saturating_sub(cached.source_bytes)
                .saturating_add(source_bytes);
            cached.source_bytes = source_bytes;
            cached.last_used = self.clock;
            self.counters.hits += 1;
            Arc::clone(&cached.index)
        } else {
            let index = Arc::new(RwLock::new(LedgerIndex::default()));
            self.entries.insert(
                path.to_path_buf(),
                CacheEntry {
                    index: Arc::clone(&index),
                    source_bytes,
                    last_used: self.clock,
                },
            );
            self.source_bytes = self.source_bytes.saturating_add(source_bytes);
            self.counters.entries_created += 1;
            index
        };
        let retired = self.evict(path);
        (index, retired)
    }

    fn get(&mut self, path: &Path) -> Option<Arc<RwLock<LedgerIndex>>> {
        self.clock = self.clock.wrapping_add(1);
        let cached = self.entries.get_mut(path)?;
        cached.last_used = self.clock;
        Some(Arc::clone(&cached.index))
    }

    fn update_weight(
        &mut self,
        path: &Path,
        source_bytes: u64,
        expected: &Arc<RwLock<LedgerIndex>>,
    ) -> Vec<CacheEntry> {
        self.clock = self.clock.wrapping_add(1);
        let Some(cached) = self.entries.get_mut(path) else {
            return Vec::new();
        };
        if !Arc::ptr_eq(&cached.index, expected) {
            return Vec::new();
        }
        self.source_bytes = self
            .source_bytes
            .saturating_sub(cached.source_bytes)
            .saturating_add(source_bytes);
        cached.source_bytes = source_bytes;
        cached.last_used = self.clock;
        self.evict(path)
    }

    fn remove(&mut self, path: &Path) -> Option<CacheEntry> {
        let removed = self.entries.remove(path)?;
        self.source_bytes = self.source_bytes.saturating_sub(removed.source_bytes);
        Some(removed)
    }

    fn evict(&mut self, protected: &Path) -> Vec<CacheEntry> {
        let mut retired = Vec::new();
        while self.entries.len() > self.max_entries
            || (self.source_bytes > self.weight_limit() && self.entries.len() > 1)
        {
            let candidate = self
                .entries
                .iter()
                .filter(|(path, cached)| {
                    path.as_path() != protected && Arc::strong_count(&cached.index) == 1
                })
                .min_by_key(|(_, cached)| cached.last_used)
                .map(|(path, _)| path.clone());
            let Some(candidate) = candidate else { break };
            if let Some(removed) = self.remove(&candidate) {
                self.counters.evictions += 1;
                retired.push(removed);
            }
        }
        retired
    }

    /// Configured byte budget for cached ledger indexes.
    fn weight_limit(&self) -> u64 {
        self.max_source_bytes
    }
}

fn cache() -> &'static Mutex<IndexCache> {
    static CACHE: OnceLock<Mutex<IndexCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(IndexCache::from_env()))
}

pub(super) fn entry(path: &Path, source_bytes: u64) -> Arc<RwLock<LedgerIndex>> {
    let (index, retired, probe_stats) = {
        let mut cache = cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (index, retired) = cache.entry(path, source_bytes);
        let probe_stats = (!retired.is_empty() && probe_enabled()).then(|| cache.stats());
        (index, retired, probe_stats)
    };
    if let Some(stats) = probe_stats {
        emit_probe("evict", path, stats);
    }
    // Large indexes can contain millions of allocations. Free them after the
    // cache lock is released so unrelated Groups can keep reading.
    drop(retired);
    index
}

pub(super) fn get(path: &Path) -> Option<Arc<RwLock<LedgerIndex>>> {
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(path)
}

pub(super) fn update_weight(path: &Path, source_bytes: u64, expected: &Arc<RwLock<LedgerIndex>>) {
    let (retired, probe_stats) = {
        let mut cache = cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let retired = cache.update_weight(path, source_bytes, expected);
        let probe_stats = (!retired.is_empty() && probe_enabled()).then(|| cache.stats());
        (retired, probe_stats)
    };
    if let Some(stats) = probe_stats {
        emit_probe("evict", path, stats);
    }
    drop(retired);
}

pub(super) fn invalidate(path: &Path) {
    let (retired, probe_stats) = {
        let mut cache = cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let retired = cache.remove(path);
        let probe_stats = if retired.is_some() {
            cache.counters.invalidations += 1;
            probe_enabled().then(|| cache.stats())
        } else {
            None
        };
        (retired, probe_stats)
    };
    if let Some(stats) = probe_stats {
        emit_probe("invalidate", path, stats);
    }
    drop(retired);
}

pub(super) fn note_rebuild(path: &Path) {
    INDEX_REBUILDS.fetch_add(1, Ordering::Relaxed);
    if probe_enabled() {
        emit_probe("rebuild", path, stats());
    }
}

pub(super) fn stats() -> Stats {
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .stats()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_least_recently_used_entries_by_count_and_weight() {
        let mut cache = IndexCache::new(2, 10);
        let first = Path::new("first");
        let second = Path::new("second");
        let third = Path::new("third");
        cache.entry(first, 4);
        cache.entry(second, 4);
        cache.get(first);
        cache.entry(third, 4);
        assert!(cache.entries.contains_key(first));
        assert!(!cache.entries.contains_key(second));
        assert!(cache.entries.contains_key(third));
        assert!(cache.source_bytes <= 10);
    }

    #[test]
    fn honours_configured_byte_budget_and_evicts_lru() {
        let mut cache = IndexCache::new(8, 100);
        let first = Path::new("first");
        let second = Path::new("second");
        let third = Path::new("third");
        let fourth = Path::new("fourth");
        drop(cache.entry(first, 40));
        drop(cache.entry(second, 40));
        // Touch `first` so `second` becomes LRU.
        drop(cache.get(first));
        drop(cache.entry(third, 30));

        assert!(cache.entries.contains_key(first));
        assert!(!cache.entries.contains_key(second));
        assert!(cache.entries.contains_key(third));
        assert_eq!(cache.source_bytes, 70);
        assert!(cache.source_bytes <= cache.weight_limit());

        // Adding a 60-byte entry evicts `first` (now LRU) to stay within 100 bytes.
        drop(cache.entry(fourth, 60));
        assert!(!cache.entries.contains_key(first));
        assert!(cache.entries.contains_key(third));
        assert!(cache.entries.contains_key(fourth));
        assert_eq!(cache.source_bytes, 90);
        assert!(cache.source_bytes <= cache.weight_limit());
    }

    #[test]
    fn three_large_histories_round_robin_have_zero_rebuilds_after_warmup() {
        let mib = 1024 * 1024;
        let mut cache = IndexCache::new(DEFAULT_MAX_ENTRIES, DEFAULT_BUDGET_BYTES);
        let histories = [
            (Path::new("history-a"), 256 * mib),
            (Path::new("history-b"), 256 * mib),
            (Path::new("history-c"), 256 * mib),
        ];

        // Warm-up pass: each history creates one entry.
        for (path, weight) in histories {
            let (entry, retired) = cache.entry(path, weight);
            assert!(retired.is_empty());
            assert!(cache.update_weight(path, weight, &entry).is_empty());
        }
        assert_eq!(cache.entries.len(), 3);
        assert_eq!(cache.stats().entries_created, 3);
        assert_eq!(cache.stats().evictions, 0);

        // Steady-state round-robin: zero evictions and zero re-creations.
        for _ in 0..5 {
            for (path, weight) in histories {
                let (entry, retired) = cache.entry(path, weight);
                assert!(
                    retired.is_empty(),
                    "{} triggered an eviction",
                    path.display()
                );
                assert!(cache.update_weight(path, weight, &entry).is_empty());
            }
        }
        let stats = cache.stats();
        assert_eq!(stats.entries, 3);
        assert_eq!(stats.entries_created, 3);
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.hits, 15);
        assert_eq!(stats.budget_bytes, 768 * mib);
        assert_eq!(stats.budget_limit_bytes, DEFAULT_BUDGET_BYTES);
    }

    #[test]
    fn retains_single_oversized_entry_when_alone_and_evicts_once_idle() {
        let mut cache = IndexCache::new(4, 10);
        let large = Path::new("oversized");
        let small = Path::new("small");
        let active = cache.entry(large, 20).0;
        assert!(cache.update_weight(large, 20, &active).is_empty());
        // While pinned by `active`, adding `small` keeps both so the reader's
        // entry stays addressable without forcing a second copy.
        drop(cache.entry(small, 2));
        assert_eq!(cache.entries.len(), 2);
        assert!(cache.entries.contains_key(large));
        assert!(cache.entries.contains_key(small));

        // Once the reader drops its handle, the oversized idle entry is evicted.
        drop(active);
        let (_, retired) = cache.entry(small, 2);
        assert_eq!(retired.len(), 1);
        assert!(!cache.entries.contains_key(large));
        assert!(cache.entries.contains_key(small));
        assert_eq!(cache.source_bytes, 2);
    }

    #[test]
    fn pinned_entry_is_reused_without_forcing_second_copy() {
        let mut cache = IndexCache::new(1, 10);
        let first = Path::new("first");
        let second = Path::new("second");
        let pinned = cache.entry(first, 8).0;
        let _other = cache.entry(second, 8).0;

        // `first` is still pinned in the cache; another caller for `first` gets
        // the exact same Arc rather than allocating a second full index.
        let reused = cache.entry(first, 8).0;
        assert!(Arc::ptr_eq(&pinned, &reused));
        assert_eq!(cache.stats().entries_created, 2);
    }

    #[test]
    fn updates_weight_and_evicts_the_idle_lru_entry() {
        let mut cache = IndexCache::new(3, 10);
        let first = Path::new("first");
        let second = Path::new("second");
        let third = Path::new("third");
        drop(cache.entry(first, 3));
        drop(cache.entry(second, 4));
        drop(cache.entry(third, 3));
        let first_index = cache.get(first).expect("first entry");

        cache.update_weight(first, 5, &first_index);

        assert!(cache.entries.contains_key(first));
        assert!(!cache.entries.contains_key(second));
        assert!(cache.entries.contains_key(third));
        assert_eq!(cache.source_bytes, 8);
    }

    #[test]
    fn counts_hits_creations_evictions_and_pinned_entries() {
        let mut cache = IndexCache::new(1, 10);
        let first = Path::new("first");
        let second = Path::new("second");
        drop(cache.entry(first, 4));
        drop(cache.entry(first, 4));
        let active = cache.entry(second, 6).0;

        let stats = cache.stats();
        assert_eq!(stats.entries, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.entries_created, 2);
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.pinned, 1);
        assert_eq!(stats.budget_bytes, 6);
        assert_eq!(stats.largest_budget_bytes, 6);
        assert_eq!(stats.budget_limit_bytes, 10);
        drop(active);
        assert_eq!(cache.stats().pinned, 0);
    }

    #[test]
    fn defers_eviction_while_an_entry_is_in_use() {
        let mut cache = IndexCache::new(1, 10);
        let first = Path::new("first");
        let second = Path::new("second");
        let active = cache.entry(first, 4).0;
        let second_index = cache.entry(second, 4).0;
        assert_eq!(cache.entries.len(), 2);

        drop(active);
        drop(cache.entry(second, 4));

        assert!(!cache.entries.contains_key(first));
        assert!(cache.entries.contains_key(second));
        assert_eq!(Arc::strong_count(&second_index), 2);
    }
}
