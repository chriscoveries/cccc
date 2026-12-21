use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::ledger::snapshot::{Location, Snapshot, Source};

use super::relay_rank;

const DEFAULT_MAX_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_MAX_ENTRIES: usize = 64;
const MAX_BYTES_ENV: &str = "CCCC_LEDGER_LOOKUP_CACHE_BYTES";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactLocation {
    offset: u64,
    len: u32,
    source: u16,
}

impl CompactLocation {
    fn from_location(loc: Location) -> Self {
        Self {
            offset: loc.offset,
            len: loc.end.saturating_sub(loc.offset) as u32,
            source: loc.source as u16,
        }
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
    fn push(&mut self, id: &str, position: usize) -> u64 {
        let pos = position as u32;
        self.bytes.extend_from_slice(id.as_bytes());
        self.ends.push(self.bytes.len() as u32);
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
        (id.len() as u64).saturating_add(24)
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
    fn from_event(event: &Event, location: Location) -> Self {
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
        Self {
            id: event.id.clone(),
            client_hash,
            relay,
            location: CompactLocation::from_location(location),
        }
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
    estimated_bytes: u64,
}

impl LookupProjection {
    fn rebuild(snapshot: &Snapshot) -> io::Result<Self> {
        let mut projection = Self::default();
        let offsets = snapshot.visit(&[], |event, location| {
            projection.push_delta(LookupDelta::from_event(&event, location));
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
        let mut tail = Vec::new();
        let offsets = snapshot.visit(&self.offsets, |event, location| {
            tail.push(LookupDelta::from_event(&event, location));
            ControlFlow::Continue(())
        })?;
        for delta in tail {
            self.push_delta(delta);
        }
        self.sources = snapshot.sources.clone();
        self.offsets = offsets;
        Ok(())
    }

    fn push_delta(&mut self, delta: LookupDelta) {
        let position = self.locations.len();
        let pos_u32 = position as u32;
        self.locations.push(delta.location);
        let mut bytes = std::mem::size_of::<CompactLocation>() as u64;
        bytes = bytes.saturating_add(self.positions.push(&delta.id, position));
        if let Some(hash) = delta.client_hash {
            if let Some(previous) = self.client_ids.insert(hash, pos_u32) {
                self.client_collisions.push((hash, previous));
                bytes = bytes.saturating_add(16);
            } else {
                bytes = bytes.saturating_add(24);
            }
        }
        if let Some((source_id, rank)) = delta.relay {
            let keep_existing = self
                .relays
                .get(&source_id)
                .is_some_and(|&(_, held_rank)| held_rank >= rank);
            if !keep_existing {
                let extra = if self.relays.contains_key(&source_id) {
                    0
                } else {
                    (source_id.len() as u64).saturating_add(32)
                };
                self.relays.insert(source_id, (pos_u32, rank));
                bytes = bytes.saturating_add(extra);
            }
        }
        self.estimated_bytes = self.estimated_bytes.saturating_add(bytes);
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
        if let Some(existing) = self.entries.get_mut(path)
            && Arc::ptr_eq(&existing.projection, projection)
        {
            self.total_bytes = self
                .total_bytes
                .saturating_sub(existing.weight)
                .saturating_add(weight);
            existing.weight = weight;
            existing.last_used = stamp;
            self.evict_excess(path);
        }
    }

    fn invalidate(&mut self, path: &Path) {
        if let Some(removed) = self.entries.remove(path) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.weight);
            LOOKUP_RESETS.fetch_add(1, Ordering::Relaxed);
        }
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
                .or_else(|| {
                    self.entries
                        .iter()
                        .filter(|(path, _)| path.as_path() != keep)
                        .min_by_key(|(_, entry)| entry.last_used)
                })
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

fn configured_max_bytes() -> u64 {
    std::env::var(MAX_BYTES_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|&bytes| bytes > 0)
        .unwrap_or(DEFAULT_MAX_BYTES)
}

fn cache() -> &'static Mutex<LookupCache> {
    LOOKUP_CACHE.get_or_init(|| {
        Mutex::new(LookupCache::new(
            configured_max_bytes(),
            DEFAULT_MAX_ENTRIES,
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
                        "estimated_bytes": projection.estimated_bytes,
                        "entries": projection.locations.len(),
                    })
                ));
            }
        }
    }
    let weight = projection.estimated_bytes;
    drop(projection);
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .update_weight(path, weight, &entry);
    Ok((entry, snapshot))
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
    projection.push_delta(LookupDelta::from_event(event, location));
    projection.sources[active_idx] = source;
    projection.offsets[active_idx] = end;
    let weight = projection.estimated_bytes;
    drop(projection);
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .update_weight(path, weight, &cached);
}

pub(super) fn invalidate(path: &Path) {
    cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .invalidate(path);
}

pub(super) fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    let (entry, snapshot) = current_with_snapshot(path)?;
    let location = {
        let projection = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        projection
            .positions
            .get(event_id)
            .and_then(|position| projection.locations.get(position))
            .map(|loc| loc.to_location())
    };
    let Some(location) = location else {
        return Ok(None);
    };
    Ok(snapshot.events(&[location])?.into_iter().next())
}

pub(super) fn find_idempotent(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    let (entry, snapshot) = current_with_snapshot(path)?;
    let hash = hash_client_key(kind, by, client_id);
    let candidates = {
        let projection = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        projection.client_candidates(hash)
    };
    for location in candidates {
        if let Some(event) = snapshot.events(&[location])?.into_iter().next()
            && event.kind == kind
            && event.by == by
            && event
                .data
                .get("client_id")
                .and_then(serde_json::Value::as_str)
                == Some(client_id)
        {
            return Ok(Some(event));
        }
    }
    Ok(None)
}

pub(super) fn find_relay(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    let (entry, snapshot) = current_with_snapshot(path)?;
    let location = {
        let projection = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        projection
            .relays
            .get(source_event_id)
            .and_then(|&(position, _)| projection.locations.get(position as usize))
            .map(|loc| loc.to_location())
    };
    let Some(location) = location else {
        return Ok(None);
    };
    Ok(snapshot.events(&[location])?.into_iter().next())
}

pub(super) fn event_positions(
    path: &Path,
    event_ids: &[&str],
) -> io::Result<HashMap<String, usize>> {
    if event_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let (entry, _snapshot) = current_with_snapshot(path)?;
    let projection = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut resolved = HashMap::with_capacity(event_ids.len());
    for &event_id in event_ids {
        if let Some(position) = projection.positions.get(event_id) {
            resolved.insert(event_id.to_owned(), position);
        }
    }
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
}
