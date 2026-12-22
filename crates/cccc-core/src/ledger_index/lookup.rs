use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::ledger::snapshot::{Location, Snapshot, Source};

use super::relay_rank;

const DEFAULT_MAX_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_MAX_ENTRIES: usize = 64;
const MAX_BYTES_ENV: &str = "CCCC_LEDGER_LOOKUP_CACHE_BYTES";
const MAX_ENTRIES_ENV: &str = "CCCC_LEDGER_LOOKUP_MAX_ENTRIES";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactLocation {
    offset: u64,
    len: u32,
    source: u16,
}

impl CompactLocation {
    fn try_from_location(loc: Location) -> Option<Self> {
        let len = u32::try_from(loc.end.saturating_sub(loc.offset)).ok()?;
        let source = u16::try_from(loc.source).ok()?;
        Some(Self {
            offset: loc.offset,
            len,
            source,
        })
    }

    fn to_location(self) -> Location {
        Location {
            source: self.source as usize,
            offset: self.offset,
            end: self.offset.saturating_add(u64::from(self.len)),
        }
    }
}

fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

fn hash_client_key(kind: &str, by: &str, client_id: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for part in [
        kind.as_bytes(),
        &[0xff],
        by.as_bytes(),
        &[0xff],
        client_id.as_bytes(),
    ] {
        for &b in part {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x100000001b3);
        }
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

#[derive(Default)]
struct PositionIndex {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    buckets: HashMap<u64, u32>,
    collisions: Vec<(u64, u32)>,
}

impl PositionIndex {
    fn try_push(&mut self, id: &str, position: usize) -> Option<()> {
        let pos = u32::try_from(position).ok()?;
        let new_len = u32::try_from(self.bytes.len().checked_add(id.len())?).ok()?;
        self.bytes.extend_from_slice(id.as_bytes());
        self.ends.push(new_len);
        let hash = hash_bytes(id.as_bytes());
        if let Some(&existing) = self.buckets.get(&hash) {
            if self.id_at(existing as usize) == id {
                self.buckets.insert(hash, pos);
            } else if let Some(index) = self
                .collisions
                .iter()
                .position(|(h, p)| *h == hash && self.id_at(*p as usize) == id)
            {
                self.collisions[index].1 = pos;
            } else {
                self.collisions.push((hash, pos));
            }
        } else {
            self.buckets.insert(hash, pos);
        }
        Some(())
    }

    fn heap_bytes(&self) -> u64 {
        let bytes_cap = self.bytes.capacity() as u64;
        let ends_cap =
            (self.ends.capacity() as u64).saturating_mul(std::mem::size_of::<u32>() as u64);
        // HashBrown allocates ~capacity * 8/7 slots of (K, V) plus 1 control
        // byte per slot; 24 bytes per capacity slot is a conservative bound for
        // (u64, u32) entries.
        let buckets_cap = (self.buckets.capacity() as u64).saturating_mul(24);
        let collisions_cap =
            (self.collisions.capacity() * std::mem::size_of::<(u64, u32)>()) as u64;
        bytes_cap
            .saturating_add(ends_cap)
            .saturating_add(buckets_cap)
            .saturating_add(collisions_cap)
    }

    fn id_at(&self, position: usize) -> &str {
        let Some(&end) = self.ends.get(position) else {
            return "";
        };
        let start = if position == 0 {
            0
        } else {
            self.ends[position - 1] as usize
        };
        std::str::from_utf8(&self.bytes[start..end as usize]).unwrap_or("")
    }

    fn get(&self, id: &str) -> Option<usize> {
        let hash = hash_bytes(id.as_bytes());
        let &pos = self.buckets.get(&hash)?;
        if self.id_at(pos as usize) == id {
            return Some(pos as usize);
        }
        self.collisions
            .iter()
            .find(|(h, p)| *h == hash && self.id_at(*p as usize) == id)
            .map(|(_, p)| *p as usize)
    }

    fn contains_key(&self, id: &str) -> bool {
        self.get(id).is_some()
    }
}

struct LookupDelta {
    id: String,
    client_hash: Option<u64>,
    relay: Option<(String, u8)>,
    location: CompactLocation,
}

impl LookupDelta {
    fn try_from_event(event: &Event, location: Location) -> Option<Self> {
        let location = CompactLocation::try_from_location(location)?;
        let client_hash = event
            .data
            .get("client_id")
            .and_then(serde_json::Value::as_str)
            .map(|client_id| hash_client_key(&event.kind, &event.by, client_id));
        let rank = relay_rank(event);
        let relay = if rank > 0 {
            event
                .data
                .get("src_event_id")
                .and_then(serde_json::Value::as_str)
                .map(|source_id| (source_id.to_owned(), rank))
        } else {
            None
        };
        Some(Self {
            id: event.id.clone(),
            client_hash,
            relay,
            location,
        })
    }
}

#[derive(Default)]
struct LookupProjection {
    sources: Vec<Source>,
    offsets: Vec<u64>,
    locations: Vec<CompactLocation>,
    positions: PositionIndex,
    client_ids: HashMap<u64, u32>,
    client_collisions: Vec<(u64, u32)>,
    relays: HashMap<String, (u32, u8)>,
    relay_key_bytes: u64,
    /// Set when any segment index, record length, position, or string-buffer
    /// offset would overflow the compact representation. Callers must fall back
    /// to the full `LedgerIndex` rather than serving wrapped coordinates.
    overflowed: bool,
}

impl LookupProjection {
    fn rebuild(snapshot: &Snapshot) -> io::Result<Self> {
        let mut projection = Self::default();
        let offsets = snapshot.visit(&[], |event, location| {
            let Some(delta) = LookupDelta::try_from_event(&event, location) else {
                projection.overflowed = true;
                return ControlFlow::Break(());
            };
            projection.push_delta(delta);
            if projection.overflowed {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        })?;
        projection.sources = snapshot.sources.clone();
        projection.offsets = offsets;
        Ok(projection)
    }

    /// Read newly committed records past `self.offsets` into compact deltas
    /// and apply them only after the whole read succeeds, never retaining
    /// decoded `Event` payloads in memory.
    fn catch_up(&mut self, snapshot: &Snapshot) -> io::Result<()> {
        if self.overflowed {
            self.sources = snapshot.sources.clone();
            return Ok(());
        }
        let mut tail = Vec::new();
        let mut overflowed = false;
        let offsets = snapshot.visit(&self.offsets, |event, location| {
            let Some(delta) = LookupDelta::try_from_event(&event, location) else {
                overflowed = true;
                return ControlFlow::Break(());
            };
            tail.push(delta);
            ControlFlow::Continue(())
        })?;
        if overflowed {
            self.overflowed = true;
            self.sources = snapshot.sources.clone();
            return Ok(());
        }
        for delta in tail {
            self.push_delta(delta);
            if self.overflowed {
                self.sources = snapshot.sources.clone();
                return Ok(());
            }
        }
        self.sources = snapshot.sources.clone();
        self.offsets = offsets;
        Ok(())
    }

    fn push_delta(&mut self, delta: LookupDelta) {
        if self.overflowed {
            return;
        }
        let position = self.locations.len();
        let Ok(pos_u32) = u32::try_from(position) else {
            self.overflowed = true;
            return;
        };
        if self.positions.try_push(&delta.id, position).is_none() {
            self.overflowed = true;
            return;
        }
        self.locations.push(delta.location);
        if let Some(hash) = delta.client_hash
            && let Some(previous) = self.client_ids.insert(hash, pos_u32)
        {
            self.client_collisions.push((hash, previous));
        }
        if let Some((source_id, rank)) = delta.relay {
            let keep_existing = self
                .relays
                .get(&source_id)
                .is_some_and(|&(_, held_rank)| held_rank >= rank);
            if !keep_existing {
                if !self.relays.contains_key(&source_id) {
                    self.relay_key_bytes = self
                        .relay_key_bytes
                        .saturating_add(source_id.capacity() as u64);
                }
                self.relays.insert(source_id, (pos_u32, rank));
            }
        }
    }

    /// Conservative heap-byte accounting for this projection, covering compact
    /// locations, position index buffers/buckets/collisions, client and relay
    /// maps, and per-source metadata.
    fn heap_bytes(&self) -> u64 {
        let sources_bytes = (self.sources.capacity() * std::mem::size_of::<Source>()) as u64
            + self
                .sources
                .iter()
                .map(|source| source.path.as_os_str().len() as u64)
                .sum::<u64>();
        let offsets_bytes = (self.offsets.capacity() * std::mem::size_of::<u64>()) as u64;
        let locations_bytes =
            (self.locations.capacity() * std::mem::size_of::<CompactLocation>()) as u64;
        let positions_bytes = self.positions.heap_bytes();
        // HashMap<u64, u32>: ~24 B per capacity slot (entry + control byte + load headroom).
        let client_ids_bytes = (self.client_ids.capacity() as u64).saturating_mul(24);
        let client_collisions_bytes =
            (self.client_collisions.capacity() * std::mem::size_of::<(u64, u32)>()) as u64;
        // HashMap<String, (u32, u8)>: ~48 B per capacity slot + owned key heap bytes.
        let relays_bytes = (self.relays.capacity() as u64)
            .saturating_mul(48)
            .saturating_add(self.relay_key_bytes);

        (std::mem::size_of::<Self>() as u64)
            .saturating_add(sources_bytes)
            .saturating_add(offsets_bytes)
            .saturating_add(locations_bytes)
            .saturating_add(positions_bytes)
            .saturating_add(client_ids_bytes)
            .saturating_add(client_collisions_bytes)
            .saturating_add(relays_bytes)
    }

    fn client_candidates(&self, hash: u64) -> Vec<Location> {
        let Some(&latest) = self.client_ids.get(&hash) else {
            return Vec::new();
        };
        let mut locations = Vec::with_capacity(1);
        if let Some(&loc) = self.locations.get(latest as usize) {
            locations.push(loc.to_location());
        }
        for &(collision_hash, pos) in self.client_collisions.iter().rev() {
            if collision_hash == hash
                && let Some(&loc) = self.locations.get(pos as usize)
            {
                locations.push(loc.to_location());
            }
        }
        locations
    }
}

struct LookupCacheEntry {
    projection: Arc<RwLock<LookupProjection>>,
    weight: u64,
    last_used: u64,
}

struct LookupCache {
    entries: HashMap<PathBuf, LookupCacheEntry>,
    total_bytes: u64,
    tick: u64,
    max_bytes: u64,
    max_entries: usize,
}

impl LookupCache {
    fn new(max_bytes: u64, max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            total_bytes: 0,
            tick: 0,
            max_bytes: max_bytes.max(1),
            max_entries: max_entries.max(1),
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.saturating_add(1);
        self.tick
    }

    fn entry(&mut self, path: &Path) -> Arc<RwLock<LookupProjection>> {
        let stamp = self.next_tick();
        if let Some(existing) = self.entries.get_mut(path) {
            existing.last_used = stamp;
            return Arc::clone(&existing.projection);
        }
        let projection = Arc::new(RwLock::new(LookupProjection::default()));
        self.entries.insert(
            path.to_path_buf(),
            LookupCacheEntry {
                projection: Arc::clone(&projection),
                weight: 0,
                last_used: stamp,
            },
        );
        self.evict_excess(path);
        projection
    }

    fn get(&mut self, path: &Path) -> Option<Arc<RwLock<LookupProjection>>> {
        let stamp = self.next_tick();
        let entry = self.entries.get_mut(path)?;
        entry.last_used = stamp;
        Some(Arc::clone(&entry.projection))
    }

    fn update_weight(
        &mut self,
        path: &Path,
        weight: u64,
        projection: &Arc<RwLock<LookupProjection>>,
    ) {
        let stamp = self.next_tick();
        let matches = self
            .entries
            .get(path)
            .is_some_and(|existing| Arc::ptr_eq(&existing.projection, projection));
        if !matches {
            return;
        }
        // Match IndexCache's rule: retain one oversized entry while it is the
        // only entry so repeated lookups and concurrent callers share a single
        // projection build; once idle and another entry arrives, `evict_excess`
        // evicts it.
        if let Some(existing) = self.entries.get_mut(path) {
            self.total_bytes = self
                .total_bytes
                .saturating_sub(existing.weight)
                .saturating_add(weight);
            existing.weight = weight;
            existing.last_used = stamp;
            self.evict_excess(path);
        }
    }

    fn invalidate(&mut self, path: &Path) -> Option<LookupCacheEntry> {
        let removed = self.entries.remove(path)?;
        self.total_bytes = self.total_bytes.saturating_sub(removed.weight);
        LOOKUP_RESETS.fetch_add(1, Ordering::Relaxed);
        Some(removed)
    }

    fn evict_excess(&mut self, keep: &Path) {
        while self.entries.len() > 1
            && (self.entries.len() > self.max_entries || self.total_bytes > self.max_bytes)
        {
            let victim = self
                .entries
                .iter()
                .filter(|(path, entry)| {
                    path.as_path() != keep && Arc::strong_count(&entry.projection) == 1
                })
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(path, _)| path.clone());
            let Some(victim) = victim else {
                break;
            };
            if let Some(removed) = self.entries.remove(&victim) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.weight);
            }
        }
    }
}

static LOOKUP_CACHE: OnceLock<Mutex<LookupCache>> = OnceLock::new();
static LOOKUP_REBUILDS: AtomicU64 = AtomicU64::new(0);
static LOOKUP_RESETS: AtomicU64 = AtomicU64::new(0);

pub(super) fn resets() -> u64 {
    LOOKUP_RESETS.load(Ordering::Relaxed)
}

const MAX_SNAPSHOT_RETRIES: usize = 3;

#[cfg(test)]
std::thread_local! {
    static BEFORE_LOCATION_RESOLVE_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_EVENT_READ_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn run_before_location_resolve_hook() {
    BEFORE_LOCATION_RESOLVE_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook();
        }
    });
}

#[cfg(test)]
fn run_before_event_read_hook() {
    BEFORE_EVENT_READ_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook();
        }
    });
}

/// Configured lookup projection byte budget (`CCCC_LEDGER_LOOKUP_CACHE_BYTES`).
/// A value of `0` (or unset/invalid) selects `DEFAULT_MAX_BYTES` rather than
/// disabling caching.
fn configured_max_bytes() -> u64 {
    std::env::var(MAX_BYTES_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|&bytes| bytes > 0)
        .unwrap_or(DEFAULT_MAX_BYTES)
}

/// Configured lookup projection entry cap (`CCCC_LEDGER_LOOKUP_MAX_ENTRIES`).
/// A value of `0` (or unset/invalid) selects `DEFAULT_MAX_ENTRIES` rather than
/// disabling caching.
fn configured_max_entries() -> usize {
    std::env::var(MAX_ENTRIES_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|&entries| entries > 0)
        .unwrap_or(DEFAULT_MAX_ENTRIES)
}

fn cache() -> &'static Mutex<LookupCache> {
    LOOKUP_CACHE.get_or_init(|| {
        Mutex::new(LookupCache::new(
            configured_max_bytes(),
            configured_max_entries(),
        ))
    })
}

fn current_with_snapshot(path: &Path) -> io::Result<(Arc<RwLock<LookupProjection>>, Snapshot)> {
    let snapshot = Snapshot::open(path)?;
    let entry = cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(path);
    if entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .sources
        == snapshot.sources
    {
        return Ok((entry, snapshot));
    }
    let mut projection = entry
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let snapshot = Snapshot::open(path)?;
    if projection.sources != snapshot.sources {
        if !projection.sources.is_empty() && snapshot.extends(&projection.sources) {
            projection.catch_up(&snapshot)?;
        } else {
            let was_populated = !projection.sources.is_empty();
            *projection = LookupProjection::rebuild(&snapshot)?;
            let rebuilds = LOOKUP_REBUILDS.fetch_add(1, Ordering::Relaxed) + 1;
            let resets = if was_populated {
                LOOKUP_RESETS.fetch_add(1, Ordering::Relaxed) + 1
            } else {
                LOOKUP_RESETS.load(Ordering::Relaxed)
            };
            if std::env::var_os("CCCC_LEDGER_INDEX_PROBE").is_some_and(|v| v == "1") {
                cccc_runtime::diagnostic(format_args!(
                    "CCCC_LEDGER_LOOKUP_REBUILD {}",
                    serde_json::json!({
                        "rebuilds": rebuilds,
                        "resets": resets,
                        "estimated_bytes": projection.heap_bytes(),
                        "entries": projection.locations.len(),
                    })
                ));
            }
        }
    }
    let weight = projection.heap_bytes();
    drop(projection);
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .update_weight(path, weight, &entry);
    Ok((entry, snapshot))
}

/// Resolve a query against the cached projection while holding the same read
/// guard that proves `projection.sources == snapshot.sources` and
/// `!projection.overflowed`. Returns `Ok(None)` when the bounded retry budget
/// is exhausted or the compact projection overflowed so callers can fall back
/// to the full `LedgerIndex`.
fn resolve_with_snapshot<T>(
    path: &Path,
    mut resolve: impl FnMut(&LookupProjection) -> T,
) -> io::Result<Option<(T, Snapshot)>> {
    for _ in 0..MAX_SNAPSHOT_RETRIES {
        let (entry, snapshot) = current_with_snapshot(path)?;
        #[cfg(test)]
        run_before_location_resolve_hook();
        let projection = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if projection.sources != snapshot.sources {
            drop(projection);
            continue;
        }
        if projection.overflowed {
            return Ok(None);
        }
        let resolved = resolve(&projection);
        return Ok(Some((resolved, snapshot)));
    }
    Ok(None)
}

pub(super) fn note_append(path: &Path, event: &Event, source: Source, start: u64, end: u64) {
    let cached = cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(path);
    let Some(cached) = cached else {
        return;
    };
    let Ok(mut projection) = cached.try_write() else {
        return;
    };
    if projection.overflowed {
        return;
    }
    let Some(active_idx) = projection
        .sources
        .iter()
        .position(|token| token.path == path)
    else {
        return;
    };
    if projection.sources[active_idx].identity != source.identity {
        return;
    }
    if projection.offsets.get(active_idx).copied() != Some(start)
        || projection.positions.contains_key(&event.id)
    {
        return;
    }
    let location = Location {
        source: active_idx,
        offset: start,
        end,
    };
    let Some(delta) = LookupDelta::try_from_event(event, location) else {
        projection.overflowed = true;
        return;
    };
    projection.push_delta(delta);
    if projection.overflowed {
        return;
    }
    projection.sources[active_idx] = source;
    projection.offsets[active_idx] = end;
    let weight = projection.heap_bytes();
    drop(projection);
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .update_weight(path, weight, &cached);
}

pub(super) fn invalidate(path: &Path) {
    let removed = cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .invalidate(path);
    drop(removed);
}

fn find_event_full_index(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    let entry = super::current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(index
        .positions
        .get(event_id)
        .and_then(|&position| index.events.get(position).cloned()))
}

fn find_idempotent_full_index(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    let entry = super::current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let key = (kind.to_owned(), by.to_owned(), client_id.to_owned());
    Ok(index
        .client_ids
        .get(&key)
        .and_then(|&position| index.events.get(position).cloned()))
}

fn find_relay_full_index(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    let entry = super::current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(index
        .relays
        .get(source_event_id)
        .and_then(|&position| index.events.get(position).cloned()))
}

fn event_positions_full_index(
    path: &Path,
    event_ids: &[&str],
) -> io::Result<HashMap<String, usize>> {
    let entry = super::current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut resolved = HashMap::with_capacity(event_ids.len());
    for &event_id in event_ids {
        if let Some(&position) = index.positions.get(event_id) {
            resolved.insert(event_id.to_owned(), position);
        }
    }
    Ok(resolved)
}

/// A sealed archive can change under a snapshot: a compaction shifts it (Interrupted)
/// or renames/compresses it away (NotFound). Both are retried like a short read,
/// and the caller falls back to the full index when retries run out.
fn retryable_archive_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::UnexpectedEof | io::ErrorKind::Interrupted | io::ErrorKind::NotFound
    )
}

pub(super) fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    for _ in 0..MAX_SNAPSHOT_RETRIES {
        let Some((location, snapshot)) = resolve_with_snapshot(path, |projection| {
            projection
                .positions
                .get(event_id)
                .and_then(|position| projection.locations.get(position))
                .map(|loc| loc.to_location())
        })?
        else {
            return find_event_full_index(path, event_id);
        };
        let Some(location) = location else {
            return Ok(None);
        };
        #[cfg(test)]
        run_before_event_read_hook();
        match snapshot.events(&[location]) {
            Ok(events) => match events.into_iter().next() {
                Some(event) if event.id == event_id => return Ok(Some(event)),
                _ => continue,
            },
            Err(err) if retryable_archive_error(&err) => continue,
            Err(err) => return Err(err),
        }
    }
    find_event_full_index(path, event_id)
}

pub(super) fn find_idempotent(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    let hash = hash_client_key(kind, by, client_id);
    for _ in 0..MAX_SNAPSHOT_RETRIES {
        let Some((candidates, snapshot)) =
            resolve_with_snapshot(path, |projection| projection.client_candidates(hash))?
        else {
            return find_idempotent_full_index(path, kind, by, client_id);
        };
        let mut retry = false;
        for location in candidates {
            #[cfg(test)]
            run_before_event_read_hook();
            match snapshot.events(&[location]) {
                Ok(events) => match events.into_iter().next() {
                    Some(event)
                        if event.kind == kind
                            && event.by == by
                            && event
                                .data
                                .get("client_id")
                                .and_then(serde_json::Value::as_str)
                                == Some(client_id) =>
                    {
                        return Ok(Some(event));
                    }
                    Some(_) => continue,
                    None => {
                        retry = true;
                        break;
                    }
                },
                Err(err) if retryable_archive_error(&err) => {
                    retry = true;
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        if !retry {
            return Ok(None);
        }
    }
    find_idempotent_full_index(path, kind, by, client_id)
}

pub(super) fn find_relay(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    for _ in 0..MAX_SNAPSHOT_RETRIES {
        let Some((location, snapshot)) = resolve_with_snapshot(path, |projection| {
            projection
                .relays
                .get(source_event_id)
                .and_then(|&(position, _)| projection.locations.get(position as usize))
                .map(|loc| loc.to_location())
        })?
        else {
            return find_relay_full_index(path, source_event_id);
        };
        let Some(location) = location else {
            return Ok(None);
        };
        #[cfg(test)]
        run_before_event_read_hook();
        match snapshot.events(&[location]) {
            Ok(events) => match events.into_iter().next() {
                Some(event)
                    if relay_rank(&event) > 0
                        && event
                            .data
                            .get("src_event_id")
                            .and_then(serde_json::Value::as_str)
                            == Some(source_event_id) =>
                {
                    return Ok(Some(event));
                }
                _ => continue,
            },
            Err(err) if retryable_archive_error(&err) => continue,
            Err(err) => return Err(err),
        }
    }
    find_relay_full_index(path, source_event_id)
}

pub(super) fn event_positions(
    path: &Path,
    event_ids: &[&str],
) -> io::Result<HashMap<String, usize>> {
    if event_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let Some((resolved, _snapshot)) = resolve_with_snapshot(path, |projection| {
        let mut resolved = HashMap::with_capacity(event_ids.len());
        for &event_id in event_ids {
            if let Some(position) = projection.positions.get(event_id) {
                resolved.insert(event_id.to_owned(), position);
            }
        }
        resolved
    })?
    else {
        return event_positions_full_index(path, event_ids);
    };
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    #[test]
    fn lookup_projection_matches_full_index_through_misses_duplicates_and_relays() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");

        let mut first = Event::new("chat.message", "g_lookup");
        first.by = "peer-a".into();
        first
            .data
            .insert("client_id".into(), serde_json::json!("cid-1"));
        first.data.insert("text".into(), serde_json::json!("first"));
        crate::ledger::append(&path, &first).expect("append first");

        // Duplicate client_id: last write must win, matching LedgerIndex.
        let mut second = Event::new("chat.message", "g_lookup");
        second.by = "peer-a".into();
        second
            .data
            .insert("client_id".into(), serde_json::json!("cid-1"));
        second
            .data
            .insert("text".into(), serde_json::json!("second"));
        crate::ledger::append(&path, &second).expect("append second");

        // Duplicate event ID: last position wins.
        let mut dup_id = Event::new("chat.message", "g_lookup");
        dup_id.id = first.id.clone();
        dup_id.by = "peer-b".into();
        dup_id
            .data
            .insert("text".into(), serde_json::json!("overwritten"));
        crate::ledger::append(&path, &dup_id).expect("append dup_id");

        // Relay event (rank 2).
        let mut relay = Event::new("chat.message", "g_lookup");
        relay.by = "g_src::alice".into();
        relay
            .data
            .insert("src_group_id".into(), serde_json::json!("g_src"));
        relay
            .data
            .insert("src_event_id".into(), serde_json::json!("ev_src_1"));
        crate::ledger::append(&path, &relay).expect("append relay");

        let rebuilds_before = super::super::stats().index_rebuilds;
        assert!(!super::super::is_cached(&path));

        // Misses return None without building the full LedgerIndex.
        assert_eq!(
            crate::ledger::find_event(&path, "missing").expect("miss event"),
            None
        );
        assert_eq!(
            crate::ledger::find_idempotent(&path, "chat.message", "peer-a", "missing")
                .expect("miss idempotent"),
            None
        );
        assert_eq!(
            crate::ledger::find_relay(&path, "missing_src").expect("miss relay"),
            None
        );

        // Hits return exact latest events.
        let found_dup = crate::ledger::find_event(&path, &first.id)
            .expect("find dup")
            .expect("dup present");
        assert_eq!(found_dup.data["text"], "overwritten");

        let found_cid = crate::ledger::find_idempotent(&path, "chat.message", "peer-a", "cid-1")
            .expect("find cid")
            .expect("cid present");
        assert_eq!(found_cid.id, second.id);
        assert_eq!(found_cid.data["text"], "second");

        let found_relay = crate::ledger::find_relay(&path, "ev_src_1")
            .expect("find relay")
            .expect("relay present");
        assert_eq!(found_relay.id, relay.id);

        let positions =
            crate::ledger::event_positions(&path, &[second.id.as_str(), relay.id.as_str(), "none"])
                .expect("positions");
        assert_eq!(positions.get(&second.id), Some(&1));
        assert_eq!(positions.get(&relay.id), Some(&3));
        assert!(!positions.contains_key("none"));

        // Zero full LedgerIndex rebuilds on any converted lookup call.
        assert!(!super::super::is_cached(&path));
        assert_eq!(super::super::stats().index_rebuilds, rebuilds_before);
    }

    #[test]
    fn lookup_projection_handles_rotation_and_gzip_without_full_index_rebuild() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");

        let mut archived = Event::new("chat.message", "g_rot");
        archived.by = "peer".into();
        archived
            .data
            .insert("client_id".into(), serde_json::json!("cid-archived"));
        crate::ledger::append(&path, &archived).expect("append archived");

        // Warm lookup projection before rotation.
        assert_eq!(
            crate::ledger::find_event(&path, &archived.id)
                .expect("warm pre-rotate")
                .map(|e| e.id),
            Some(archived.id.clone())
        );

        // Rotate active ledger into a gzipped segment archive and start a fresh active file.
        let raw_bytes = std::fs::read(&path).expect("read active");
        let segments_dir = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments_dir).expect("segments dir");
        let gz_path = segments_dir.join("ledger.0001.jsonl.gz");
        let mut encoder = GzEncoder::new(
            std::fs::File::create(&gz_path).expect("create gz"),
            Compression::default(),
        );
        encoder.write_all(&raw_bytes).expect("write gz");
        encoder.finish().expect("finish gz");
        std::fs::remove_file(&path).expect("remove old active");

        let mut fresh = Event::new("chat.message", "g_rot");
        fresh.by = "peer".into();
        fresh
            .data
            .insert("client_id".into(), serde_json::json!("cid-fresh"));
        crate::ledger::append(&path, &fresh).expect("append fresh");

        let rebuilds_before = super::super::stats().index_rebuilds;
        assert_eq!(
            crate::ledger::find_idempotent(&path, "chat.message", "peer", "cid-archived")
                .expect("find archived")
                .map(|e| e.id),
            Some(archived.id.clone())
        );
        assert_eq!(
            crate::ledger::find_idempotent(&path, "chat.message", "peer", "cid-fresh")
                .expect("find fresh")
                .map(|e| e.id),
            Some(fresh.id.clone())
        );
        let positions =
            crate::ledger::event_positions(&path, &[archived.id.as_str(), fresh.id.as_str()])
                .expect("positions after rotation");
        assert_eq!(positions.get(&archived.id), Some(&0));
        assert_eq!(positions.get(&fresh.id), Some(&1));

        assert!(!super::super::is_cached(&path));
        assert_eq!(super::super::stats().index_rebuilds, rebuilds_before);
    }

    #[test]
    fn lookup_projection_handles_concurrent_appends_incrementally() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");

        let first = Event::new("chat.message", "g_conc");
        crate::ledger::append(&path, &first).expect("append first");
        assert!(
            crate::ledger::find_event(&path, &first.id)
                .expect("warm")
                .is_some()
        );

        let writer_path = path.clone();
        let handle = std::thread::spawn(move || {
            let mut ids = Vec::new();
            for i in 0..8 {
                let mut ev = Event::new("chat.message", "g_conc");
                ev.by = "writer".into();
                ev.data
                    .insert("client_id".into(), serde_json::json!(format!("c-{i}")));
                crate::ledger::append(&writer_path, &ev).expect("concurrent append");
                ids.push(ev.id);
            }
            ids
        });
        let written_ids = handle.join().expect("writer join");

        let rebuilds_before = super::super::stats().index_rebuilds;
        for (i, id) in written_ids.iter().enumerate() {
            let found =
                crate::ledger::find_idempotent(&path, "chat.message", "writer", &format!("c-{i}"))
                    .expect("lookup concurrent")
                    .expect("event present");
            assert_eq!(&found.id, id);
        }
        assert!(!super::super::is_cached(&path));
        assert_eq!(super::super::stats().index_rebuilds, rebuilds_before);
    }

    #[test]
    fn lookup_projection_cache_honours_byte_budget_with_lru_eviction() {
        let mut cache = LookupCache::new(100, 8);
        let p1 = PathBuf::from("/tmp/g1/ledger.jsonl");
        let p2 = PathBuf::from("/tmp/g2/ledger.jsonl");
        let p3 = PathBuf::from("/tmp/g3/ledger.jsonl");

        let e1 = cache.entry(&p1);
        cache.update_weight(&p1, 45, &e1);
        drop(e1);
        let e2 = cache.entry(&p2);
        cache.update_weight(&p2, 45, &e2);
        drop(e2);
        // Touch p1 so p2 becomes least-recently used.
        assert!(cache.get(&p1).is_some());

        let e3 = cache.entry(&p3);
        cache.update_weight(&p3, 45, &e3);
        drop(e3);

        assert!(cache.entries.contains_key(&p1));
        assert!(!cache.entries.contains_key(&p2));
        assert!(cache.entries.contains_key(&p3));
        assert!(cache.total_bytes <= 100);
    }

    #[test]
    fn lookup_projection_rederives_offset_when_compaction_shifts_event_bytes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");

        let mut dropped = Event::new("chat.message", "g_shift");
        dropped
            .data
            .insert("text".into(), serde_json::json!("p".repeat(256)));
        crate::ledger::append(&path, &dropped).expect("append dropped");

        let mut target = Event::new("chat.message", "g_shift");
        target
            .data
            .insert("text".into(), serde_json::json!("moved-target"));
        crate::ledger::append(&path, &target).expect("append target");

        // Warm the projection so `target` is cached at a non-zero byte offset.
        let initial = crate::ledger::find_event(&path, &target.id)
            .expect("warm read")
            .expect("target present");
        assert_eq!(initial.data["text"], serde_json::json!("moved-target"));

        let resets_before = super::super::stats().lookup_resets;

        // Rewrite the active ledger so `target` moves to offset 0 and a decoy
        // event occupies the old byte range where `target` used to live.
        let mut decoy = Event::new("chat.message", "g_shift");
        decoy
            .data
            .insert("text".into(), serde_json::json!("d".repeat(512)));
        let rewritten = temp.path().join("ledger.jsonl.rewritten");
        {
            let mut file = std::fs::File::create(&rewritten).expect("create rewritten");
            writeln!(
                file,
                "{}",
                serde_json::to_string(&target).expect("target json")
            )
            .expect("write target");
            writeln!(
                file,
                "{}",
                serde_json::to_string(&decoy).expect("decoy json")
            )
            .expect("write decoy");
            file.sync_all().expect("sync rewritten");
        }
        std::fs::rename(&rewritten, &path).expect("replace ledger");

        let after = crate::ledger::find_event(&path, &target.id)
            .expect("read after rewrite")
            .expect("target still present");
        assert_eq!(after.id, target.id);
        assert_eq!(after.data["text"], serde_json::json!("moved-target"));
        assert!(
            crate::ledger::find_event(&path, &dropped.id)
                .expect("read dropped")
                .is_none()
        );
        let found_decoy = crate::ledger::find_event(&path, &decoy.id)
            .expect("read decoy")
            .expect("decoy present");
        assert_eq!(found_decoy.id, decoy.id);
        assert!(super::super::stats().lookup_resets > resets_before);
    }

    fn build_synthetic_projection(path: &Path, event_count: usize) -> (LookupProjection, Event) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create ledger dir");
        }
        let mut last = None;
        for i in 0..event_count {
            let mut ev = Event::new("chat.message", "g_budget");
            ev.by = "peer-a".into();
            ev.data
                .insert("client_id".into(), serde_json::json!(format!("cid-{i}")));
            ev.data
                .insert("text".into(), serde_json::json!(format!("msg-{i}")));
            crate::ledger::append(path, &ev).expect("append synthetic");
            last = Some(ev);
        }
        let snapshot = Snapshot::open(path).expect("open snapshot");
        let projection = LookupProjection::rebuild(&snapshot).expect("rebuild projection");
        (projection, last.expect("non-empty synthetic"))
    }

    /// Rotate the active ledger into a gzipped sealed segment, leaving no
    /// active file. Returns the bytes that moved into the archive.
    fn seal_active_into_archive(path: &Path) -> Vec<u8> {
        let raw_bytes = std::fs::read(path).expect("read active");
        let segments_dir = path
            .parent()
            .expect("parent")
            .parent()
            .expect("state dir")
            .join("ledger/segments");
        std::fs::create_dir_all(&segments_dir).expect("segments dir");
        let gz_path = segments_dir.join("ledger.0001.jsonl.gz");
        let mut encoder = GzEncoder::new(
            std::fs::File::create(&gz_path).expect("create gz"),
            Compression::default(),
        );
        encoder.write_all(&raw_bytes).expect("write gz");
        encoder.finish().expect("finish gz");
        std::fs::remove_file(path).expect("remove old active");
        raw_bytes
    }

    struct ArchiveHookGuard;
    impl Drop for ArchiveHookGuard {
        fn drop(&mut self) {
            BEFORE_EVENT_READ_HOOK.with(|slot| *slot.borrow_mut() = None);
        }
    }

    /// Install a one-shot hook that reshapes the sealed archive between the
    /// snapshot's source check and the event read.
    fn install_archive_reshape_hook(path: &Path, replace: bool) {
        let hook_path = path.to_path_buf();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_clone = Arc::clone(&fired);
        BEFORE_EVENT_READ_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                if fired_clone.swap(true, Ordering::SeqCst) {
                    return;
                }
                let segments_dir = hook_path
                    .parent()
                    .expect("parent")
                    .parent()
                    .expect("state dir")
                    .join("ledger/segments");
                let gz_path = segments_dir.join("ledger.0001.jsonl.gz");
                if replace {
                    // Same name, different bytes: the sealed archive changed
                    // since the snapshot, which reads as Interrupted.
                    let raw = std::fs::read(&gz_path).expect("read gz");
                    let mut decoder = GzDecoder::new(std::io::Cursor::new(raw));
                    let mut plain = Vec::new();
                    std::io::Read::read_to_end(&mut decoder, &mut plain).expect("gunzip");
                    let mut extra = Event::new("chat.message", "g_archive");
                    extra
                        .data
                        .insert("text".into(), serde_json::json!("extra-sealed-event"));
                    plain.extend_from_slice(
                        format!("{}\n", serde_json::to_string(&extra).expect("extra json"))
                            .as_bytes(),
                    );
                    let mut encoder = GzEncoder::new(
                        std::fs::File::create(&gz_path).expect("rewrite gz"),
                        Compression::default(),
                    );
                    encoder.write_all(&plain).expect("rewrite plain");
                    encoder.finish().expect("finish rewrite");
                } else {
                    // Renamed away: the snapshot's archive path is NotFound.
                    std::fs::rename(&gz_path, segments_dir.join("ledger.0001.jsonl.gz.gone"))
                        .expect("move gz away");
                }
            }));
        });
    }

    #[test]
    fn find_event_retries_when_a_sealed_archive_changes_before_the_read() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("state/ledger/ledger.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        let mut target = Event::new("chat.message", "g_arch");
        target
            .data
            .insert("text".into(), serde_json::json!("archived-target"));
        crate::ledger::append(&path, &target).expect("append target");
        assert_eq!(
            crate::ledger::find_event(&path, &target.id)
                .expect("warm")
                .map(|e| e.id),
            Some(target.id.clone())
        );
        seal_active_into_archive(&path);

        let _guard = ArchiveHookGuard;
        install_archive_reshape_hook(&path, true);
        let found = find_event(&path, &target.id)
            .expect("find_event across archive change")
            .expect("target must be found");
        assert_eq!(found.id, target.id);
        assert_eq!(found.data["text"], "archived-target");
    }

    #[test]
    fn find_idempotent_retries_when_a_sealed_archive_is_replaced_before_the_read() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("state/ledger/ledger.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        let mut target = Event::new("chat.message", "g_arch");
        target.by = "peer-a".into();
        target
            .data
            .insert("client_id".into(), serde_json::json!("cid-arch"));
        crate::ledger::append(&path, &target).expect("append target");
        assert_eq!(
            crate::ledger::find_idempotent(&path, "chat.message", "peer-a", "cid-arch")
                .expect("warm")
                .map(|e| e.id),
            Some(target.id.clone())
        );
        seal_active_into_archive(&path);

        let _guard = ArchiveHookGuard;
        install_archive_reshape_hook(&path, false);
        let found = find_idempotent(&path, "chat.message", "peer-a", "cid-arch")
            .expect("find_idempotent across archive change")
            .expect("target must be found");
        assert_eq!(found.id, target.id);
    }

    #[test]
    fn find_relay_retries_when_a_sealed_archive_changes_before_the_read() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("state/ledger/ledger.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        let mut relay = Event::new("chat.message", "g_arch");
        relay.by = "g_src::carol".into();
        relay
            .data
            .insert("src_group_id".into(), serde_json::json!("g_src"));
        relay
            .data
            .insert("src_event_id".into(), serde_json::json!("src-arch"));
        crate::ledger::append(&path, &relay).expect("append relay");
        assert_eq!(
            crate::ledger::find_relay(&path, "src-arch")
                .expect("warm")
                .map(|e| e.id),
            Some(relay.id.clone())
        );
        seal_active_into_archive(&path);

        let _guard = ArchiveHookGuard;
        install_archive_reshape_hook(&path, true);
        let found = find_relay(&path, "src-arch")
            .expect("find_relay across archive change")
            .expect("relay must be found");
        assert_eq!(found.id, relay.id);
    }

    #[test]
    fn lookup_projection_cache_evicts_mid_size_projections_by_bytes_not_count() {
        let temp = tempfile::tempdir().expect("tempdir");
        let p1 = temp.path().join("g1/ledger.jsonl");
        let p2 = temp.path().join("g2/ledger.jsonl");
        let p3 = temp.path().join("g3/ledger.jsonl");

        let (proj1, _) = build_synthetic_projection(&p1, 40);
        let (proj2, _) = build_synthetic_projection(&p2, 40);
        let (proj3, _) = build_synthetic_projection(&p3, 40);
        let w1 = proj1.heap_bytes();
        let w2 = proj2.heap_bytes();
        let w3 = proj3.heap_bytes();
        assert!(w1 > 0 && w2 > 0 && w3 > 0);

        // Allow up to 64 entries by count, but set byte budget to hold only two
        // of the three mid-size projections so eviction is driven by bytes.
        let budget = w1 + w2 + (w3 / 2).max(1);
        assert!(w1 + w2 <= budget);
        assert!(w1 + w2 + w3 > budget);
        let mut cache = LookupCache::new(budget, 64);

        let e1 = cache.entry(&p1);
        *e1.write().expect("w1") = proj1;
        cache.update_weight(&p1, w1, &e1);
        drop(e1);

        let e2 = cache.entry(&p2);
        *e2.write().expect("w2") = proj2;
        cache.update_weight(&p2, w2, &e2);
        drop(e2);

        // Touch p1 so p2 becomes least-recently used.
        assert!(cache.get(&p1).is_some());

        let e3 = cache.entry(&p3);
        *e3.write().expect("w3") = proj3;
        cache.update_weight(&p3, w3, &e3);
        drop(e3);

        assert!(cache.entries.len() < 64);
        assert!(cache.entries.contains_key(&p1));
        assert!(!cache.entries.contains_key(&p2));
        assert!(cache.entries.contains_key(&p3));
        assert!(cache.total_bytes <= budget);
    }

    #[test]
    fn lookup_projection_cache_retains_single_oversized_entry_until_evicted_by_next_entry() {
        let temp = tempfile::tempdir().expect("tempdir");
        let p_small = temp.path().join("small/ledger.jsonl");
        let p_big = temp.path().join("big/ledger.jsonl");

        let (small_proj, _) = build_synthetic_projection(&p_small, 2);
        let (big_proj, big_last) = build_synthetic_projection(&p_big, 80);
        let small_weight = small_proj.heap_bytes();
        let big_weight = big_proj.heap_bytes();
        assert!(big_weight > small_weight * 2);

        let budget = small_weight + (big_weight - small_weight) / 2;
        assert!(small_weight <= budget);
        assert!(big_weight > budget);
        let mut cache = LookupCache::new(budget, 64);

        // Single oversized projection stays cached while it is the only entry
        // (matching IndexCache's rule).
        let e_big = cache.entry(&p_big);
        *e_big.write().expect("write big") = big_proj;
        cache.update_weight(&p_big, big_weight, &e_big);
        assert!(
            e_big
                .read()
                .expect("read big")
                .positions
                .get(&big_last.id)
                .is_some()
        );
        assert!(cache.entries.contains_key(&p_big));
        assert_eq!(cache.total_bytes, big_weight);

        // Concurrent caller for the same path shares the exact same Arc/build.
        let e_big_concurrent = cache.entry(&p_big);
        assert!(Arc::ptr_eq(&e_big, &e_big_concurrent));
        drop(e_big_concurrent);
        drop(e_big);

        // Once the oversized entry is idle and another entry arrives, it is evicted.
        let e_small = cache.entry(&p_small);
        *e_small.write().expect("write small") = small_proj;
        cache.update_weight(&p_small, small_weight, &e_small);
        drop(e_small);

        assert!(!cache.entries.contains_key(&p_big));
        assert!(cache.entries.contains_key(&p_small));
        assert!(cache.total_bytes <= budget);
    }

    #[test]
    fn lookup_projection_concurrent_callers_share_single_build() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("single_flight/ledger.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        let mut ev = Event::new("chat.message", "g_single_flight");
        ev.data.insert("text".into(), serde_json::json!("hello"));
        crate::ledger::append(&path, &ev).expect("append");
        invalidate(&path);

        let before = LOOKUP_REBUILDS.load(Ordering::Relaxed);
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let p = path.clone();
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                let (entry, _snapshot) = current_with_snapshot(&p).expect("current_with_snapshot");
                entry
            }));
        }
        let entries: Vec<_> = handles
            .into_iter()
            .map(|h| h.join().expect("join"))
            .collect();
        for entry in &entries[1..] {
            assert!(Arc::ptr_eq(&entries[0], entry));
        }
        assert_eq!(LOOKUP_REBUILDS.load(Ordering::Relaxed) - before, 1);
    }

    #[test]
    fn lookup_projection_cache_never_evicts_pinned_entry_before_unpinned_victim() {
        let mut cache = LookupCache::new(100, 8);
        let p1 = PathBuf::from("/tmp/pin1/ledger.jsonl");
        let p2 = PathBuf::from("/tmp/pin2/ledger.jsonl");
        let p3 = PathBuf::from("/tmp/pin3/ledger.jsonl");

        // p1 is oldest (LRU) but remains pinned via held Arc.
        let e1_pinned = cache.entry(&p1);
        cache.update_weight(&p1, 45, &e1_pinned);

        // p2 is newer than p1 and released (unpinned).
        let e2 = cache.entry(&p2);
        cache.update_weight(&p2, 45, &e2);
        drop(e2);

        // Adding p3 exceeds the 100-byte budget: p2 must be evicted, never p1.
        let e3 = cache.entry(&p3);
        cache.update_weight(&p3, 45, &e3);
        drop(e3);

        assert!(cache.entries.contains_key(&p1));
        assert!(!cache.entries.contains_key(&p2));
        assert!(cache.entries.contains_key(&p3));
        assert!(cache.total_bytes <= 100);
        drop(e1_pinned);
    }

    #[test]
    fn compact_location_and_position_index_reject_overflow_and_fall_back() {
        assert!(
            CompactLocation::try_from_location(Location {
                source: usize::from(u16::MAX) + 1,
                offset: 0,
                end: 16,
            })
            .is_none()
        );
        assert!(
            CompactLocation::try_from_location(Location {
                source: 0,
                offset: 0,
                end: u64::from(u32::MAX) + 1,
            })
            .is_none()
        );
        if let Ok(too_large_pos) = usize::try_from(u64::from(u32::MAX) + 1) {
            let mut positions = PositionIndex::default();
            assert!(positions.try_push("ev-overflow", too_large_pos).is_none());
        }

        // Verify that an overflowed projection falls back cleanly to LedgerIndex.
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("overflow_fallback/ledger.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");

        let mut target = Event::new("chat.message", "g_ovf");
        target.by = "peer-a".into();
        target
            .data
            .insert("client_id".into(), serde_json::json!("cid-ovf"));
        target
            .data
            .insert("text".into(), serde_json::json!("from-full-index"));
        crate::ledger::append(&path, &target).expect("append target");

        let mut relay = Event::new("chat.message", "g_ovf");
        relay.by = "g_src::alice".into();
        relay
            .data
            .insert("src_group_id".into(), serde_json::json!("g_src"));
        relay
            .data
            .insert("src_event_id".into(), serde_json::json!("src-ovf"));
        crate::ledger::append(&path, &relay).expect("append relay");

        let (entry, _snapshot) = current_with_snapshot(&path).expect("warm projection");
        entry.write().expect("mark overflowed").overflowed = true;

        let found = find_event(&path, &target.id)
            .expect("find_event fallback")
            .expect("target present");
        assert_eq!(found.id, target.id);
        assert_eq!(found.data["text"], "from-full-index");

        let found_cid = find_idempotent(&path, "chat.message", "peer-a", "cid-ovf")
            .expect("find_idempotent fallback")
            .expect("cid present");
        assert_eq!(found_cid.id, target.id);

        let found_relay = find_relay(&path, "src-ovf")
            .expect("find_relay fallback")
            .expect("relay present");
        assert_eq!(found_relay.id, relay.id);

        let positions = event_positions(&path, &[target.id.as_str(), relay.id.as_str()])
            .expect("event_positions fallback");
        assert_eq!(positions.get(&target.id), Some(&0));
        assert_eq!(positions.get(&relay.id), Some(&1));
    }

    #[test]
    fn compaction_between_source_check_and_read_retries_and_verifies_identity() {
        struct HookGuard;
        impl Drop for HookGuard {
            fn drop(&mut self) {
                BEFORE_LOCATION_RESOLVE_HOOK.with(|slot| *slot.borrow_mut() = None);
                BEFORE_EVENT_READ_HOOK.with(|slot| *slot.borrow_mut() = None);
            }
        }
        let _guard = HookGuard;

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("compaction_race/ledger.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");

        let mut padding = Event::new("chat.message", "g_race");
        padding
            .data
            .insert("text".into(), serde_json::json!("x".repeat(256)));
        crate::ledger::append(&path, &padding).expect("append padding");

        let mut target = Event::new("chat.message", "g_race");
        target
            .data
            .insert("text".into(), serde_json::json!("real-target"));
        crate::ledger::append(&path, &target).expect("append target");

        let mut relay = Event::new("chat.message", "g_race");
        relay.by = "g_src::bob".into();
        relay
            .data
            .insert("src_group_id".into(), serde_json::json!("g_src"));
        relay
            .data
            .insert("src_event_id".into(), serde_json::json!("src-race"));
        crate::ledger::append(&path, &relay).expect("append relay");

        // Warm projection before hook fires.
        assert_eq!(
            find_event(&path, &target.id)
                .expect("warm event")
                .map(|e| e.id),
            Some(target.id.clone())
        );

        let hook_path = path.clone();
        let hook_target = target.clone();
        let hook_relay = relay.clone();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_clone = Arc::clone(&fired);
        let rewritten = temp.path().join("compaction_race/ledger.jsonl.rewritten");

        BEFORE_LOCATION_RESOLVE_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                if fired_clone.swap(true, Ordering::SeqCst) {
                    return;
                }
                let mut decoy = Event::new("chat.message", "g_race");
                decoy
                    .data
                    .insert("text".into(), serde_json::json!("y".repeat(512)));
                let mut file = std::fs::File::create(&rewritten).expect("create rewritten");
                writeln!(
                    file,
                    "{}",
                    serde_json::to_string(&hook_target).expect("target json")
                )
                .expect("write target");
                writeln!(
                    file,
                    "{}",
                    serde_json::to_string(&hook_relay).expect("relay json")
                )
                .expect("write relay");
                writeln!(
                    file,
                    "{}",
                    serde_json::to_string(&decoy).expect("decoy json")
                )
                .expect("write decoy");
                file.sync_all().expect("sync rewritten");
                std::fs::rename(&rewritten, &hook_path).expect("replace ledger");
                // Force the cached projection to refresh to the new snapshot while
                // the outer caller still holds the old Snapshot.
                let _ = current_with_snapshot(&hook_path);
            }));
        });

        let found = find_event(&path, &target.id)
            .expect("find_event across compaction")
            .expect("target must be found");
        assert!(fired.load(Ordering::SeqCst));
        assert_eq!(found.id, target.id);
        assert_eq!(found.data["text"], "real-target");

        let found_relay = find_relay(&path, "src-race")
            .expect("find_relay across compaction")
            .expect("relay must be found");
        assert_eq!(found_relay.id, relay.id);

        let positions = event_positions(&path, &[target.id.as_str(), relay.id.as_str()])
            .expect("event_positions after compaction");
        assert_eq!(positions.get(&target.id), Some(&0));
        assert_eq!(positions.get(&relay.id), Some(&1));
    }
}
