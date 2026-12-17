use cccc_contracts::Event;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};

use crate::ledger::{
    EventLocation, IndexedEventRef, SourceRevision, read_events_at_locations, revisions,
    stream_source_locations, visit_sources_metadata, visit_sources_with_locations,
};

mod cache;
mod queries;
pub(crate) use queries::{
    events_after, find_event, find_idempotent, find_relay, fold_status, inspect,
    inspect_event_status, inspect_positions, inspect_status, inspect_status_metadata, read_all,
    visit_events, visit_status,
};

type ClientKey = (Box<str>, Box<str>, Box<str>);
type RelayEntry = (u32, u8);

/// Maximum parsed events retained in memory per ledger index.
pub const DEFAULT_MAX_RETAINED_EVENTS: usize = 4_096;
const DEFAULT_MAX_RETAINED_EVENT_BYTES: u64 = 16 * 1024 * 1024;

struct CachedEvent {
    event: Event,
    bytes: u64,
    stamp: u64,
}

struct EventCache {
    entries: HashMap<usize, CachedEvent>,
    order: BTreeMap<u64, usize>,
    bytes: u64,
    clock: u64,
    max_events: usize,
    max_bytes: u64,
}

impl Default for EventCache {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_RETAINED_EVENTS,
            DEFAULT_MAX_RETAINED_EVENT_BYTES,
        )
    }
}

impl EventCache {
    fn new(max_events: usize, max_bytes: u64) -> Self {
        Self {
            entries: HashMap::new(),
            order: BTreeMap::new(),
            bytes: 0,
            clock: 0,
            max_events,
            max_bytes,
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn contains(&self, position: usize) -> bool {
        self.entries.contains_key(&position)
    }

    fn peek(&self, position: usize) -> Option<&Event> {
        self.entries.get(&position).map(|cached| &cached.event)
    }

    fn get(&mut self, position: usize) -> Option<Event> {
        let cached = self.entries.get_mut(&position)?;
        self.order.remove(&cached.stamp);
        self.clock = self.clock.wrapping_add(1);
        cached.stamp = self.clock;
        self.order.insert(cached.stamp, position);
        Some(cached.event.clone())
    }

    fn remove(&mut self, position: usize) {
        if let Some(removed) = self.entries.remove(&position) {
            self.order.remove(&removed.stamp);
            self.bytes = self.bytes.saturating_sub(removed.bytes);
        }
    }

    fn insert(&mut self, position: usize, event: Event, bytes: u64) {
        self.remove(position);
        if self.max_events == 0 || bytes > self.max_bytes {
            return;
        }
        while self.entries.len() >= self.max_events
            || self.bytes.saturating_add(bytes) > self.max_bytes
        {
            let Some((_, oldest_position)) = self.order.pop_first() else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&oldest_position) {
                self.bytes = self.bytes.saturating_sub(evicted.bytes);
            }
        }
        self.clock = self.clock.wrapping_add(1);
        let stamp = self.clock;
        self.order.insert(stamp, position);
        self.entries.insert(
            position,
            CachedEvent {
                event,
                bytes,
                stamp,
            },
        );
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

#[derive(Default)]
struct LedgerIndex {
    revisions: Vec<SourceRevision>,
    locations: Vec<EventLocation>,
    events: Mutex<EventCache>,
    positions: HashMap<String, usize>,
    client_ids: HashMap<ClientKey, u32>,
    relays: HashMap<Box<str>, RelayEntry>,
    actor_generations: HashMap<String, usize>,
    index_bytes: u64,
}

impl LedgerIndex {
    fn rebuild(path: &Path, revisions: Vec<SourceRevision>) -> io::Result<Self> {
        Self::rebuild_with_limits(
            path,
            revisions,
            DEFAULT_MAX_RETAINED_EVENTS,
            DEFAULT_MAX_RETAINED_EVENT_BYTES,
        )
    }

    fn rebuild_with_limits(
        path: &Path,
        revisions: Vec<SourceRevision>,
        max_events: usize,
        max_bytes: u64,
    ) -> io::Result<Self> {
        let mut index = Self {
            revisions,
            events: Mutex::new(EventCache::new(max_events, max_bytes)),
            ..Self::default()
        };
        let sources = index.revisions.clone();
        visit_sources_metadata(path, &sources, |meta, location| {
            index.index_event_ref(meta, location);
        })?;
        Ok(index)
    }

    fn rebuild_returning_events(
        path: &Path,
        revisions: Vec<SourceRevision>,
    ) -> io::Result<(Self, Vec<Event>)> {
        let mut index = Self {
            revisions,
            events: Mutex::new(EventCache::default()),
            ..Self::default()
        };
        let sources = index.revisions.clone();
        let mut all_events = Vec::new();
        visit_sources_with_locations(path, &sources, |event, location| {
            index.index_event_metadata(&event, location);
            all_events.push(event);
        })?;
        Ok((index, all_events))
    }

    fn len(&self) -> usize {
        self.locations.len()
    }

    fn index_event_ref(&mut self, meta: &IndexedEventRef<'_>, location: EventLocation) -> usize {
        let position = self.locations.len();
        self.locations.push(location);
        let mut overhead = std::mem::size_of::<EventLocation>() as u64;
        let id = meta.id.to_owned();
        let id_cap = id.capacity() as u64;
        if self.positions.insert(id, position).is_none() {
            overhead = overhead
                .saturating_add(id_cap)
                .saturating_add(std::mem::size_of::<(String, usize)>() as u64);
        }
        let compact_pos = u32::try_from(position).unwrap_or(u32::MAX);
        if let Some(client_id) = meta.client_id {
            let key: ClientKey = (
                meta.kind.to_owned().into_boxed_str(),
                meta.by.to_owned().into_boxed_str(),
                client_id.to_owned().into_boxed_str(),
            );
            let key_bytes = (key.0.len() + key.1.len() + key.2.len()) as u64;
            if self.client_ids.insert(key, compact_pos).is_none() {
                overhead = overhead
                    .saturating_add(key_bytes)
                    .saturating_add(std::mem::size_of::<(ClientKey, u32)>() as u64);
            }
        }
        if let Some(relay_bytes) = index_relay(&mut self.relays, meta, compact_pos) {
            overhead = overhead.saturating_add(relay_bytes);
        }
        if let Some(actor_bytes) =
            index_actor_generation(meta, position, &mut self.actor_generations)
        {
            overhead = overhead.saturating_add(actor_bytes);
        }
        self.index_bytes = self.index_bytes.saturating_add(overhead);
        position
    }

    fn index_event_metadata(&mut self, event: &Event, location: EventLocation) -> usize {
        let meta = event_metadata_ref(event);
        self.index_event_ref(&meta, location)
    }

    fn push(&mut self, event: Event, location: EventLocation, next_revisions: Vec<SourceRevision>) {
        let position = self.index_event_metadata(&event, location);
        let event_bytes = estimate_event_bytes(&event);
        self.events
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(position, event, event_bytes);
        self.revisions = next_revisions;
    }

    fn estimated_bytes(&self) -> u64 {
        let retained = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bytes();
        self.index_bytes.saturating_add(retained)
    }

    fn cache_weight(&self) -> u64 {
        self.revisions
            .iter()
            .map(|revision| revision.len)
            .sum::<u64>()
            .max(self.estimated_bytes())
    }

    fn peek_cached(&self, position: usize) -> Option<Event> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .peek(position)
            .cloned()
    }

    fn get_cached_positions(&self, positions: &[usize], touch: bool) -> Option<Vec<Event>> {
        let mut cache = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut result = Vec::with_capacity(positions.len());
        for &position in positions {
            let event = if touch {
                cache.get(position)?
            } else {
                cache.peek(position)?.clone()
            };
            result.push(event);
        }
        Some(result)
    }

    fn load_positions_locked(
        &self,
        positions: &[usize],
        cache_misses: bool,
    ) -> io::Result<Vec<Event>> {
        let mut resolved: Vec<Option<Event>> = vec![None; positions.len()];
        let mut missing: Vec<(usize, usize, EventLocation)> = Vec::new();
        {
            let mut cache = self
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (slot, &position) in positions.iter().enumerate() {
                let cached = if cache_misses {
                    cache.get(position)
                } else {
                    cache.peek(position).cloned()
                };
                if let Some(event) = cached {
                    resolved[slot] = Some(event);
                } else if let Some(&location) = self.locations.get(position) {
                    missing.push((slot, position, location));
                }
            }
        }
        if !missing.is_empty() {
            let locations: Vec<EventLocation> = missing.iter().map(|&(_, _, loc)| loc).collect();
            let loaded = read_events_at_locations(&self.revisions, &locations)?;
            if cache_misses {
                let mut cache = self
                    .events
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for ((slot, position, _), event) in missing.into_iter().zip(loaded) {
                    let bytes = estimate_event_bytes(&event);
                    cache.insert(position, event.clone(), bytes);
                    resolved[slot] = Some(event);
                }
            } else {
                for ((slot, _, _), event) in missing.into_iter().zip(loaded) {
                    resolved[slot] = Some(event);
                }
            }
        }
        Ok(resolved.into_iter().flatten().collect())
    }

    fn load_all_events_locked(&self) -> io::Result<Vec<Event>> {
        let mut events = Vec::with_capacity(self.locations.len());
        let cache_empty = self.retained_event_count() == 0;
        let mut pos = 0;
        while pos < self.locations.len() {
            if !cache_empty && let Some(event) = self.peek_cached(pos) {
                events.push(event);
                pos += 1;
                continue;
            }
            let run_start = pos;
            let source = self.locations[pos].source;
            if cache_empty {
                while pos < self.locations.len() && self.locations[pos].source == source {
                    pos += 1;
                }
            } else {
                let cache = self
                    .events
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while pos < self.locations.len()
                    && self.locations[pos].source == source
                    && !cache.contains(pos)
                {
                    pos += 1;
                }
            }
            let source_path = &self
                .revisions
                .get(source as usize)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing ledger source"))?
                .path;
            stream_source_locations(
                source_path,
                run_start,
                &self.locations[run_start..pos],
                |_, event| {
                    events.push(event);
                    ControlFlow::<()>::Continue(())
                },
            )?;
        }
        Ok(events)
    }

    fn visit_events_locked<T>(
        &self,
        mut visit: impl FnMut(usize, &Event) -> ControlFlow<T>,
    ) -> io::Result<Option<T>> {
        let cache_empty = self.retained_event_count() == 0;
        let mut pos = 0;
        while pos < self.locations.len() {
            if !cache_empty && let Some(event) = self.peek_cached(pos) {
                if let ControlFlow::Break(done) = visit(pos, &event) {
                    return Ok(Some(done));
                }
                pos += 1;
                continue;
            }
            let run_start = pos;
            let source = self.locations[pos].source;
            if cache_empty {
                while pos < self.locations.len() && self.locations[pos].source == source {
                    pos += 1;
                }
            } else {
                let cache = self
                    .events
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while pos < self.locations.len()
                    && self.locations[pos].source == source
                    && !cache.contains(pos)
                {
                    pos += 1;
                }
            }
            let source_path = &self
                .revisions
                .get(source as usize)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing ledger source"))?
                .path;
            if let Some(done) = stream_source_locations(
                source_path,
                run_start,
                &self.locations[run_start..pos],
                |position, event| visit(position, &event),
            )? {
                return Ok(Some(done));
            }
        }
        Ok(None)
    }

    fn retained_event_count(&self) -> usize {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    #[cfg(test)]
    fn retained_event_bytes(&self) -> u64 {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bytes()
    }
}

fn event_metadata_ref(event: &Event) -> IndexedEventRef<'_> {
    IndexedEventRef {
        id: &event.id,
        kind: &event.kind,
        group_id: &event.group_id,
        by: &event.by,
        client_id: event
            .data
            .get("client_id")
            .and_then(serde_json::Value::as_str),
        src_group_id: event
            .data
            .get("src_group_id")
            .and_then(serde_json::Value::as_str),
        src_event_id: event
            .data
            .get("src_event_id")
            .and_then(serde_json::Value::as_str),
        actor_id: if event.kind == "actor.add" {
            event
                .data
                .get("actor")
                .and_then(serde_json::Value::as_object)
                .and_then(|actor| actor.get("id"))
                .and_then(serde_json::Value::as_str)
        } else {
            None
        },
    }
}

fn index_actor_generation(
    meta: &IndexedEventRef<'_>,
    position: usize,
    actor_generations: &mut HashMap<String, usize>,
) -> Option<u64> {
    if meta.kind != "actor.add" {
        return None;
    }
    if let Some(actor_id) = meta
        .actor_id
        .map(str::trim)
        .filter(|actor_id| !actor_id.is_empty())
    {
        let actor_id = actor_id.to_owned();
        let bytes = (actor_id.capacity() + std::mem::size_of::<(String, usize)>()) as u64;
        if actor_generations.insert(actor_id, position).is_none() {
            return Some(bytes);
        }
    }
    None
}

fn estimate_event_bytes(event: &Event) -> u64 {
    let strings = [
        &event.id,
        &event.ts,
        &event.kind,
        &event.group_id,
        &event.scope_key,
        &event.by,
    ]
    .into_iter()
    .map(|value| value.capacity() as u64)
    .sum::<u64>();
    (std::mem::size_of::<Event>() as u64)
        .saturating_add(strings)
        .saturating_add(estimate_map_bytes(&event.data))
}

fn estimate_map_bytes(map: &serde_json::Map<String, serde_json::Value>) -> u64 {
    map.iter()
        .map(|(key, value)| key.capacity() as u64 + estimate_value_bytes(value))
        .sum::<u64>()
        .saturating_add((map.len() * std::mem::size_of::<(String, serde_json::Value)>()) as u64)
}

fn estimate_value_bytes(value: &serde_json::Value) -> u64 {
    match value {
        serde_json::Value::String(value) => value.capacity() as u64,
        serde_json::Value::Array(values) => values
            .iter()
            .map(estimate_value_bytes)
            .sum::<u64>()
            .saturating_add((values.capacity() * std::mem::size_of::<serde_json::Value>()) as u64),
        serde_json::Value::Object(map) => estimate_map_bytes(map),
        _ => std::mem::size_of::<serde_json::Value>() as u64,
    }
}

fn current(path: &Path) -> io::Result<Arc<RwLock<LedgerIndex>>> {
    // Observe the sources under the stable ledger lock, then release it before
    // taking the index lock below so the lock order stays index -> ledger.
    // Compaction renames the active file and adds segments; outside the lock a
    // look can miss a source, and a partial list can even match a cached one
    // (path, length and mtime are not a file generation), returning stale events.
    let observed = {
        let _source_lock = crate::ledger::acquire_reader_lock(path)?;
        revisions(path)?
    };
    let weight = observed.iter().map(|revision| revision.len).sum();
    let entry = cache::entry(path, weight);
    if entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .revisions
        == observed
    {
        return Ok(entry);
    }
    let mut index = entry
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // Metadata and events must describe the same committed history. Refresh
    // after both locks: another reader or append may have updated the index
    // while this reader waited. Appenders release the writer lock before
    // note_append takes the index lock, so this order cannot form a lock cycle.
    let source_lock = crate::ledger::acquire_reader_lock(path)?;
    let next_revisions = revisions(path)?;
    if index.revisions != next_revisions {
        *index = LedgerIndex::rebuild(path, next_revisions)?;
        cache::note_rebuild();
    }
    let weight = index.cache_weight();
    drop(source_lock);
    drop(index);
    cache::update_weight(path, weight, &entry);
    Ok(entry)
}

pub(crate) fn note_append(path: &Path, event: &Event, encoded_len: usize) {
    let cached = cache::get(path);
    let Some(cached) = cached else { return };
    let Ok(next_revisions) = revisions(path) else {
        return;
    };
    let mut index = cached
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if index.revisions == next_revisions {
        // A rebuild already included this committed append.
        return;
    }
    let previous_len = index
        .revisions
        .iter()
        .find(|revision| revision.path == path)
        .map(|revision| revision.len);
    let next_source = next_revisions
        .iter()
        .enumerate()
        .find(|(_, revision)| revision.path == path)
        .map(|(source, revision)| (source, revision.len));
    let other_sources_unchanged = index
        .revisions
        .iter()
        .filter(|revision| revision.path != path)
        .eq(next_revisions
            .iter()
            .filter(|revision| revision.path != path));
    let exact_location = previous_len
        .zip(next_source)
        .and_then(|(before, (source, after))| {
            (after == before.saturating_add(encoded_len as u64))
                .then(|| EventLocation::new(source, before, after).ok())
                .flatten()
        });
    // A delayed callback may describe an event already loaded by a rebuild,
    // while the file has grown by a different event of the same encoded size.
    if let Some(location) = exact_location
        && other_sources_unchanged
        && !index.positions.contains_key(&event.id)
    {
        index.push(event.clone(), location, next_revisions);
        let weight = index.cache_weight();
        drop(index);
        cache::update_weight(path, weight, &cached);
    } else {
        index.revisions.clear();
    }
}

pub use cache::Stats;

/// Read-only diagnostics of the shared ledger index cache.
pub fn stats() -> Stats {
    cache::stats()
}

/// Number of parsed events currently retained in memory for `path`, if cached.
pub fn retained_events_for_path(path: &Path) -> Option<usize> {
    cache::get(path).map(|entry| {
        entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retained_event_count()
    })
}

pub(crate) fn invalidate_path(path: &Path) {
    cache::invalidate(path);
}

/// How surely a message is the copy the local cross-group transport delivered,
/// not a manual forward that also names its source: 2 for a current copy,
/// authored `<source group>::<author>`; 1 for a copy from an earlier release,
/// which carries the transport's `cross_group:<source event>:<this group>`
/// client ID; 0 otherwise.
fn relay_rank_parts(
    kind: &str,
    group_id: &str,
    by: &str,
    src_group_id: Option<&str>,
    src_event_id: Option<&str>,
    client_id: Option<&str>,
) -> u8 {
    if kind != "chat.message" {
        return 0;
    }
    let source_group = src_group_id.map(str::trim).unwrap_or_default();
    let source_event = src_event_id.map(str::trim).unwrap_or_default();
    if source_group.is_empty() || source_event.is_empty() {
        return 0;
    }
    if by
        .strip_prefix(source_group)
        .and_then(|rest| rest.strip_prefix("::"))
        .is_some_and(|author| !author.is_empty())
    {
        2
    } else if client_id
        .map(str::trim)
        .unwrap_or_default()
        .strip_prefix("cross_group:")
        .and_then(|rest| rest.strip_prefix(source_event))
        .and_then(|rest| rest.strip_prefix(':'))
        == Some(group_id)
    {
        1
    } else {
        0
    }
}

#[cfg(test)]
fn relay_rank(event: &Event) -> u8 {
    let meta = event_metadata_ref(event);
    relay_rank_parts(
        meta.kind,
        meta.group_id,
        meta.by,
        meta.src_group_id,
        meta.src_event_id,
        meta.client_id,
    )
}

// Every reader wants the delivery, so a manual forward naming the same source
// is never indexed. The transport writes its copy first; a later message can
// replace it only by being a current copy where an earlier-release form held,
// so a forward that copies the old client ID cannot hide the delivery.
fn index_relay(
    relays: &mut HashMap<Box<str>, RelayEntry>,
    meta: &IndexedEventRef<'_>,
    position: u32,
) -> Option<u64> {
    let rank = relay_rank_parts(
        meta.kind,
        meta.group_id,
        meta.by,
        meta.src_group_id,
        meta.src_event_id,
        meta.client_id,
    );
    let source_id = meta.src_event_id.filter(|_| rank > 0)?;
    if relays
        .get(source_id)
        .is_some_and(|&(_, held_rank)| held_rank >= rank)
    {
        return None;
    }
    let key = source_id.to_owned().into_boxed_str();
    let bytes = (key.len() + std::mem::size_of::<(Box<str>, RelayEntry)>()) as u64;
    relays
        .insert(key, (position, rank))
        .is_none()
        .then_some(bytes)
}

#[cfg(test)]
pub(crate) fn is_cached(path: &Path) -> bool {
    cache::get(path).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use fs2::FileExt;
    #[cfg(unix)]
    use std::fs::File;
    #[cfg(unix)]
    use std::thread;
    #[cfg(unix)]
    use std::time::{Duration, Instant};

    #[test]
    fn delayed_notification_cannot_apply_an_already_indexed_event_for_a_new_append() {
        use std::io::Write;

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let mut second = first.clone();
        second.id = "x".repeat(first.id.len());
        crate::ledger::append(&path, &first).expect("first event");
        assert_eq!(
            crate::ledger::read_all(&path).expect("cold index"),
            vec![first.clone()]
        );

        // Model the interval after a second writer commits and before its
        // callback. The first writer's callback may arrive during this interval.
        let mut encoded = serde_json::to_vec(&second).expect("encode");
        encoded.push(b'\n');
        let source_lock = crate::ledger::acquire_writer_lock(&path).expect("writer lock");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("source");
        file.write_all(&encoded).expect("second event");
        file.sync_data().expect("commit");
        drop(source_lock);
        note_append(&path, &first, encoded.len());
        assert_eq!(
            crate::ledger::read_all(&path).expect("current index"),
            vec![first, second.clone()]
        );
        note_append(&path, &second, encoded.len());
        let entry = cache::get(&path).expect("cache");
        assert_eq!(
            entry.read().expect("index").revisions,
            revisions(&path).expect("revisions")
        );
    }

    #[test]
    fn a_warm_query_waits_for_a_rotation_in_progress() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");
        assert_eq!(
            crate::ledger::read_all(&path).expect("warm"),
            vec![first.clone()]
        );

        // Compaction holds the writer lock while it moves sources. Even a warm
        // index must not compare against a source list taken mid-rotation.
        let rotation = crate::ledger::acquire_writer_lock(&path).expect("writer lock");
        let reader_path = path.clone();
        let reader = std::thread::spawn(move || crate::ledger::read_all(&reader_path));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(
            !reader.is_finished(),
            "a warm query must not observe sources while a rotation holds the ledger"
        );
        drop(rotation);
        assert_eq!(reader.join().expect("reader").expect("read"), vec![first]);
    }

    #[test]
    fn a_stale_warm_index_catches_up_with_an_unnotified_commit() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");
        let entry = current(&path).expect("warm index");

        // Commit without the append notification so the cache really is stale.
        let mut encoded = serde_json::to_vec(&second).expect("encode");
        encoded.push(b'\n');
        let writer = crate::ledger::acquire_writer_lock(&path).expect("writer lock");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("source");
        std::io::Write::write_all(&mut file, &encoded).expect("second event");
        file.sync_data().expect("commit");
        drop(writer);
        assert_eq!(entry.read().expect("index").len(), 1);

        let index = current(&path).expect("caught up");
        let index = index.read().expect("index");
        assert_eq!(index.len(), 2);
        assert_eq!(index.revisions, revisions(&path).expect("revisions"));
        drop(index);
        assert_eq!(
            crate::ledger::read_all(&path).expect("caught up events"),
            vec![first, second]
        );
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_cold_read_and_append_do_not_duplicate_the_committed_event() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");

        // Pause the cold reader after revision capture, before source reading.
        // Unix source-file locks are advisory; the actual writer uses its own
        // stable ledger lock, so the old implementation permits an append here.
        let source = File::open(&path).expect("source");
        source.lock_exclusive().expect("pause source reads");
        let reader_path = path.clone();
        let reader = thread::spawn(move || crate::ledger::read_all(&reader_path));
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut rebuilding = false;
        while Instant::now() < deadline {
            if cache::get(&path).is_some_and(|entry| entry.try_read().is_err()) {
                rebuilding = true;
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        let original_len = source.metadata().expect("metadata").len();
        let writer_path = path.clone();
        let writer_event = second.clone();
        let writer = thread::spawn(move || crate::ledger::append(&writer_path, &writer_event));
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline
            && source.metadata().expect("metadata").len() == original_len
        {
            thread::sleep(Duration::from_millis(1));
        }
        FileExt::unlock(&source).expect("release reader");
        reader.join().expect("reader thread").expect("read");
        writer.join().expect("writer thread").expect("append");
        assert!(rebuilding, "reader must reach the source-read barrier");
        assert_eq!(
            crate::ledger::read_all(&path).expect("cached events"),
            vec![first, second],
            "a delayed append notification must not duplicate data read during rebuild"
        );
    }

    #[test]
    fn only_delivered_copies_answer_for_their_source() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let copy = |source: &str, by: &str, client_id: Option<&str>| {
            let mut event = Event::new("chat.message", "g_dest");
            event.by = by.into();
            event.data.insert("src_group_id".into(), "g_src".into());
            event.data.insert("src_event_id".into(), source.into());
            if let Some(client_id) = client_id {
                event.data.insert("client_id".into(), client_id.into());
            }
            crate::ledger::append(&path, &event).expect("append");
            event
        };
        let delivered = copy("current", "g_src::user", None);
        // Later appends update the warm index one event at a time.
        crate::ledger::read_all(&path).expect("warm index");
        copy("current", "user", None);
        // A forward can repeat the old client ID; it must not replace either form.
        copy("current", "user", Some("cross_group:current:g_dest"));
        let legacy = copy("legacy", "peer", Some("cross_group:legacy:g_dest"));
        copy("legacy", "user", None);
        copy("legacy", "user", Some("cross_group:legacy:g_dest"));
        let manual = copy("manual", "user", None);
        assert_eq!(
            (
                relay_rank(&delivered),
                relay_rank(&legacy),
                relay_rank(&manual)
            ),
            (2, 1, 0)
        );
        // Indexing each append and a cold rebuild must agree.
        for cold in [false, true] {
            if cold {
                cache::invalidate(&path);
            }
            for (source, expected) in [
                ("current", Some(&delivered)),
                ("legacy", Some(&legacy)),
                ("manual", None),
            ] {
                assert_eq!(
                    crate::ledger::find_relay(&path, source)
                        .expect("find")
                        .map(|event| event.id),
                    expected.map(|event| event.id.clone()),
                    "{source}, cold={cold}"
                );
            }
        }
    }

    #[test]
    fn retained_parsed_events_stay_bounded_for_a_long_ledger() {
        use std::io::{BufWriter, Write};

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let total = DEFAULT_MAX_RETAINED_EVENTS + 128;
        {
            let file = std::fs::File::create(&path).expect("ledger file");
            let mut writer = BufWriter::new(file);
            for seq in 0..total {
                let mut event = Event::new("chat.message", "g_long");
                event
                    .data
                    .insert("text".into(), format!("message-{seq}").into());
                serde_json::to_writer(&mut writer, &event).expect("encode");
                writer.write_all(b"\n").expect("newline");
            }
            writer.flush().expect("flush");
        }

        let loaded = crate::ledger::read_all(&path).expect("read all");
        assert_eq!(loaded.len(), total);
        let entry = cache::get(&path).expect("cached index");
        {
            let index = entry.read().expect("index");
            assert_eq!(index.len(), total);
            assert!(index.retained_event_count() <= DEFAULT_MAX_RETAINED_EVENTS);
            assert!(index.retained_event_bytes() <= DEFAULT_MAX_RETAINED_EVENT_BYTES);
        }

        for seq in 0..32 {
            let mut event = Event::new("chat.message", "g_long");
            event
                .data
                .insert("text".into(), format!("appended-{seq}").into());
            crate::ledger::append(&path, &event).expect("append");
        }
        let index = entry.read().expect("index after append");
        assert_eq!(index.len(), total + 32);
        assert!(index.retained_event_count() <= DEFAULT_MAX_RETAINED_EVENTS);
        assert!(index.retained_event_bytes() <= DEFAULT_MAX_RETAINED_EVENT_BYTES);
    }

    #[test]
    fn reads_beyond_the_retained_bound_return_the_exact_events() {
        use std::io::{BufWriter, Write};

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let total = DEFAULT_MAX_RETAINED_EVENTS + 64;
        let mut expected = Vec::with_capacity(total);
        {
            let file = std::fs::File::create(&path).expect("ledger file");
            let mut writer = BufWriter::new(file);
            for seq in 0..total {
                let mut event = Event::new("chat.message", "g_bound");
                event.by = if seq == 2 {
                    "g_src::user".into()
                } else {
                    "user".into()
                };
                event
                    .data
                    .insert("text".into(), format!("payload-{seq}").into());
                if seq == 1 {
                    event.data.insert("client_id".into(), "early-client".into());
                }
                if seq == 2 {
                    event.data.insert("src_group_id".into(), "g_src".into());
                    event.data.insert("src_event_id".into(), "early-src".into());
                }
                serde_json::to_writer(&mut writer, &event).expect("encode");
                writer.write_all(b"\n").expect("newline");
                expected.push(event);
            }
            writer.flush().expect("flush");
        }

        let entry = current(&path).expect("warm index");
        assert!(
            entry
                .read()
                .expect("index")
                .get_cached_positions(&[0], false)
                .is_none(),
            "oldest event should be evicted once the ledger exceeds the retained bound"
        );

        assert_eq!(
            crate::ledger::find_event(&path, &expected[0].id).expect("find_event"),
            Some(expected[0].clone())
        );
        assert_eq!(
            crate::ledger::find_idempotent(&path, "chat.message", "user", "early-client")
                .expect("find_idempotent"),
            Some(expected[1].clone())
        );
        assert_eq!(
            crate::ledger::find_relay(&path, "early-src").expect("find_relay"),
            Some(expected[2].clone())
        );
        assert_eq!(
            crate::ledger::events_after(&path, &expected[0].id, 5).expect("events_after"),
            expected[1..6].to_vec()
        );
        assert_eq!(crate::ledger::read_all(&path).expect("read_all"), expected);
        let inspected = crate::ledger::inspect(&path, |events, positions| {
            (
                events.len(),
                positions.get(&expected[0].id).copied(),
                events[0].id.clone(),
                events[total - 1].id.clone(),
            )
        })
        .expect("inspect");
        assert_eq!(
            inspected,
            (
                total,
                Some(0),
                expected[0].id.clone(),
                expected[total - 1].id.clone(),
            )
        );
        let mut streamed_ids = Vec::with_capacity(total);
        crate::ledger::visit_events(&path, |pos, event, positions| {
            assert_eq!(positions.get(&event.id).copied(), Some(pos));
            streamed_ids.push(event.id.clone());
            ControlFlow::<()>::Continue(())
        })
        .expect("visit_events");
        assert_eq!(
            streamed_ids,
            expected.iter().map(|e| e.id.clone()).collect::<Vec<_>>()
        );
        let index = entry.read().expect("index after misses");
        assert!(index.retained_event_count() <= DEFAULT_MAX_RETAINED_EVENTS);
        assert!(index.retained_event_bytes() <= DEFAULT_MAX_RETAINED_EVENT_BYTES);
    }

    #[test]
    fn cold_inspect_uses_single_rebuild_without_retaining_cache_alongside_slice() {
        use std::io::{BufWriter, Write};

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let total = DEFAULT_MAX_RETAINED_EVENTS + 128;
        {
            let file = std::fs::File::create(&path).expect("ledger file");
            let mut writer = BufWriter::new(file);
            for seq in 0..total {
                let mut event = Event::new("chat.message", "g_inspect");
                event
                    .data
                    .insert("text".into(), format!("msg-{seq}").into());
                serde_json::to_writer(&mut writer, &event).expect("encode");
                writer.write_all(b"\n").expect("newline");
            }
            writer.flush().expect("flush");
        }

        let (rebuilt, all_events) =
            LedgerIndex::rebuild_returning_events(&path, revisions(&path).expect("revisions"))
                .expect("single-pass rebuild");
        assert_eq!(all_events.len(), total);
        assert_eq!(rebuilt.retained_event_count(), 0);

        let before_rebuilds = stats().index_rebuilds;
        let seen = crate::ledger::inspect_status(&path, |events, positions, _gens| {
            assert_eq!(events.len(), total);
            assert_eq!(positions.len(), total);
            events.len()
        })
        .expect("inspect_status");
        assert_eq!(seen, total);
        assert_eq!(stats().index_rebuilds, before_rebuilds + 1);
        let entry = cache::get(&path).expect("cached index");
        let index = entry.read().expect("index");
        assert!(index.retained_event_count() <= DEFAULT_MAX_RETAINED_EVENTS);
        assert!(index.retained_event_bytes() <= DEFAULT_MAX_RETAINED_EVENT_BYTES);
    }

    #[test]
    fn byte_bound_caps_large_payloads_and_rereads_gzip_segments() {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments dir");

        let mut expected = Vec::new();
        let gzip_path = segments.join("ledger.20260101T000000Z.000001.jsonl.gz");
        {
            let mut encoder = GzEncoder::new(
                std::fs::File::create(&gzip_path).expect("gzip segment"),
                Compression::default(),
            );
            for seq in 0..5 {
                let mut event = Event::new("chat.message", "g_gzip");
                event
                    .data
                    .insert("text".into(), format!("{seq}:{}", "a".repeat(4096)).into());
                serde_json::to_writer(&mut encoder, &event).expect("encode gzip");
                encoder.write_all(b"\n").expect("newline");
                expected.push(event);
            }
            encoder.finish().expect("finish gzip");
        }
        {
            let mut file = std::fs::File::create(&path).expect("active ledger");
            for seq in 5..10 {
                let mut event = Event::new("chat.message", "g_gzip");
                event
                    .data
                    .insert("text".into(), format!("{seq}:{}", "b".repeat(4096)).into());
                serde_json::to_writer(&mut file, &event).expect("encode active");
                file.write_all(b"\n").expect("newline");
                expected.push(event);
            }
        }

        let max_bytes = 12 * 1024;
        let index = LedgerIndex::rebuild_with_limits(
            &path,
            revisions(&path).expect("revisions"),
            100,
            max_bytes,
        )
        .expect("rebuild");
        assert_eq!(index.len(), expected.len());
        assert!(index.retained_event_bytes() <= max_bytes);
        assert!(index.retained_event_count() < expected.len());
        assert!(index.get_cached_positions(&[0], false).is_none());

        let mut streamed = Vec::new();
        index
            .visit_events_locked(|pos, event| {
                assert_eq!(pos, streamed.len());
                streamed.push(event.clone());
                ControlFlow::<()>::Continue(())
            })
            .expect("stream across gzip and active");
        assert_eq!(streamed, expected);
        assert!(index.retained_event_bytes() <= max_bytes);

        let all_positions: Vec<usize> = (0..expected.len()).collect();
        let reread = index
            .load_positions_locked(&all_positions, true)
            .expect("reread across gzip and active");
        assert_eq!(reread, expected);
        assert!(index.retained_event_count() > 0);
        assert!(index.retained_event_bytes() <= max_bytes);
    }

    #[test]
    fn missing_id_and_ts_events_have_stable_identity_across_index_and_reads() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let mut normal = Event::new("chat.message", "g_legacy");
        normal.by = "user".into();
        normal.data.insert("text".into(), "with-id".into());
        let normal_line = serde_json::to_string(&normal).expect("encode normal");
        let content = format!(
            "{{\"v\":1,\"kind\":\"chat.message\",\"group_id\":\"g_legacy\",\"by\":\"user\",\"data\":{{\"text\":\"missing-id-ts\"}}}}\n{normal_line}\n"
        );
        std::fs::write(&path, content).expect("write ledger");

        let first_read = crate::ledger::read_all(&path).expect("first read");
        let second_read = crate::ledger::read_all(&path).expect("second read");
        assert_eq!(first_read.len(), 2);
        assert!(!first_read[0].id.is_empty());
        assert!(!first_read[0].ts.is_empty());
        assert_eq!(first_read, second_read);

        invalidate_path(&path);
        let _ = current(&path).expect("cold metadata rebuild");
        assert_eq!(
            crate::ledger::find_event(&path, &first_read[0].id).expect("find by stable id"),
            Some(first_read[0].clone())
        );
        assert_eq!(
            crate::ledger::find_event(&path, "").expect("empty id not indexed"),
            None
        );
        let mut visited = Vec::new();
        crate::ledger::visit_events(&path, |pos, event, positions| {
            assert_eq!(positions.get(&event.id).copied(), Some(pos));
            visited.push(event.clone());
            std::ops::ControlFlow::<()>::Continue(())
        })
        .expect("visit events");
        assert_eq!(visited, first_read);
        assert_eq!(
            crate::ledger::read_all(&path).expect("read after cold rebuild"),
            first_read
        );
    }
}
