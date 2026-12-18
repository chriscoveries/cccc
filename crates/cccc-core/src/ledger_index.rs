use cccc_contracts::Event;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::ledger::snapshot::{Location, Snapshot, Source};

mod cache;
mod queries;
pub(crate) use queries::{
    events_after, find_event, find_idempotent, find_relay, inspect, inspect_activity,
    inspect_request_status, inspect_status, read_all,
};

type ClientKey = (String, String, String);
const MAX_CACHED_EVENTS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivityKind {
    ChatMessage { by: String, to: Vec<String> },
    ScheduledNotice { target_actor_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityEntry {
    pub position: usize,
    pub ts: String,
    pub kind: ActivityKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalRequestRecord {
    pub id: String,
    pub group_id: String,
    pub by: String,
    pub ts: String,
    pub position: usize,
    pub to: Vec<String>,
    pub targets_user: bool,
    pub addresses_chet: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestStatusProjection {
    pub local_requests: Vec<LocalRequestRecord>,
    pub replies: HashMap<String, HashMap<String, usize>>,
    pub cancellations: HashMap<String, usize>,
}

#[derive(Default)]
struct EventLru {
    entries: HashMap<usize, (u64, Event)>,
    order: VecDeque<(usize, u64)>,
    clock: u64,
    estimated_bytes: u64,
}

impl EventLru {
    fn peek(&self, position: usize) -> Option<Event> {
        self.entries.get(&position).map(|(_, event)| event.clone())
    }

    fn insert(&mut self, position: usize, event: Event) {
        let bytes = estimate_event_bytes(&event);
        self.clock = self.clock.wrapping_add(1);
        let stamp = self.clock;
        if let Some((old_stamp, old_event)) = self.entries.get_mut(&position) {
            self.estimated_bytes = self
                .estimated_bytes
                .saturating_sub(estimate_event_bytes(old_event))
                .saturating_add(bytes);
            *old_stamp = stamp;
            *old_event = event;
            self.order.push_back((position, stamp));
            return;
        }
        while self.entries.len() >= MAX_CACHED_EVENTS {
            let Some((candidate, candidate_stamp)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&candidate)
                .is_some_and(|(current, _)| *current == candidate_stamp)
                && let Some((_, removed)) = self.entries.remove(&candidate)
            {
                self.estimated_bytes = self
                    .estimated_bytes
                    .saturating_sub(estimate_event_bytes(&removed));
            }
        }
        self.entries.insert(position, (stamp, event));
        self.order.push_back((position, stamp));
        self.estimated_bytes = self.estimated_bytes.saturating_add(bytes);
        if self.order.len() > MAX_CACHED_EVENTS.saturating_mul(4) {
            self.order.retain(|(pos, st)| {
                self.entries
                    .get(pos)
                    .is_some_and(|(current, _)| *current == *st)
            });
        }
    }
}

#[derive(Default)]
struct LedgerIndex {
    sources: Vec<Source>,
    offsets: Vec<u64>,
    locations: Vec<Location>,
    positions: HashMap<String, usize>,
    client_ids: HashMap<ClientKey, usize>,
    relays: HashMap<String, (u8, usize)>,
    actor_generations: HashMap<String, usize>,
    activity_entries: Vec<ActivityEntry>,
    request_status: RequestStatusProjection,
    events_lru: EventLru,
    projection_bytes: u64,
}

impl LedgerIndex {
    fn rebuild(snapshot: &Snapshot) -> io::Result<Self> {
        let mut index = Self::default();
        let offsets = snapshot.visit(&[], |event, location| {
            index.push_event(event, location);
            ControlFlow::Continue(())
        })?;
        index.sources = snapshot.sources.clone();
        index.offsets = offsets;
        Ok(index)
    }

    fn estimated_bytes(&self) -> u64 {
        self.projection_bytes
            .saturating_add(self.events_lru.estimated_bytes)
    }

    fn push_event(&mut self, event: Event, location: Location) {
        let position = self.locations.len();
        self.locations.push(location);
        self.positions.insert(event.id.clone(), position);
        let mut added_bytes = (std::mem::size_of::<Location>() as u64)
            .saturating_add(event.id.capacity() as u64)
            .saturating_add(32);
        if let Some(client_id) = event
            .data
            .get("client_id")
            .and_then(serde_json::Value::as_str)
        {
            added_bytes = added_bytes
                .saturating_add(event.kind.len() as u64)
                .saturating_add(event.by.len() as u64)
                .saturating_add(client_id.len() as u64)
                .saturating_add(48);
            self.client_ids.insert(
                (event.kind.clone(), event.by.clone(), client_id.to_owned()),
                position,
            );
        }
        index_relay(&mut self.relays, &event, position);
        index_actor_generation(&event, position, &mut self.actor_generations);
        added_bytes = added_bytes.saturating_add(index_activity(
            &event,
            position,
            &mut self.activity_entries,
        ));
        added_bytes = added_bytes.saturating_add(index_request_status(
            &event,
            position,
            &mut self.request_status,
        ));
        self.projection_bytes = self.projection_bytes.saturating_add(added_bytes);
        self.events_lru.insert(position, event);
    }
}

fn index_actor_generation(
    event: &Event,
    position: usize,
    actor_generations: &mut HashMap<String, usize>,
) {
    if event.kind != "actor.add" {
        return;
    }
    if let Some(actor_id) = event
        .data
        .get("actor")
        .and_then(serde_json::Value::as_object)
        .and_then(|actor| actor.get("id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|actor_id| !actor_id.is_empty())
    {
        actor_generations.insert(actor_id.to_owned(), position);
    }
}

fn string_array_field(data: &serde_json::Map<String, serde_json::Value>, key: &str) -> Vec<String> {
    data.get(key)
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn index_activity(event: &Event, position: usize, entries: &mut Vec<ActivityEntry>) -> u64 {
    match event.kind.as_str() {
        "chat.message" => {
            let to = string_array_field(&event.data, "to");
            let bytes = (std::mem::size_of::<ActivityEntry>() as u64)
                .saturating_add(event.ts.len() as u64)
                .saturating_add(event.by.len() as u64)
                .saturating_add(to.iter().map(|s| s.len() as u64 + 24).sum::<u64>());
            entries.push(ActivityEntry {
                position,
                ts: event.ts.clone(),
                kind: ActivityKind::ChatMessage {
                    by: event.by.clone(),
                    to,
                },
            });
            bytes
        }
        "system.notify"
            if event.data.get("kind").and_then(serde_json::Value::as_str) == Some("automation")
                && event
                    .data
                    .get("context")
                    .and_then(|context| context.get("run_kind"))
                    .and_then(serde_json::Value::as_str)
                    != Some("manual") =>
        {
            if let Some(target_actor_id) = event
                .data
                .get("target_actor_id")
                .and_then(serde_json::Value::as_str)
            {
                let bytes = (std::mem::size_of::<ActivityEntry>() as u64)
                    .saturating_add(event.ts.len() as u64)
                    .saturating_add(target_actor_id.len() as u64);
                entries.push(ActivityEntry {
                    position,
                    ts: event.ts.clone(),
                    kind: ActivityKind::ScheduledNotice {
                        target_actor_id: target_actor_id.to_owned(),
                    },
                });
                bytes
            } else {
                0
            }
        }
        _ => 0,
    }
}

fn connect_reply_author_from_event(event: &Event) -> Option<String> {
    let connect = event.data.get("connect_message")?.as_object()?;
    if connect
        .get("reply_to")
        .is_none_or(serde_json::Value::is_null)
    {
        return None;
    }
    let instance_id = connect
        .get("source")
        .and_then(serde_json::Value::as_object)
        .and_then(|source| source.get("instance_id"))
        .and_then(serde_json::Value::as_str)?;
    if event.by != format!("connect:{instance_id}") {
        return None;
    }
    let sender = connect
        .get("sender")
        .and_then(serde_json::Value::as_object)?;
    let sender_id = sender.get("id").and_then(serde_json::Value::as_str)?;
    let generation = match sender.get("generation")? {
        serde_json::Value::String(value) => value.clone(),
        serde_json::Value::Number(value) => value.to_string(),
        _ => return None,
    };
    Some(format!("connect:{instance_id}:{sender_id}:{generation}"))
}

fn index_request_status(
    event: &Event,
    position: usize,
    projection: &mut RequestStatusProjection,
) -> u64 {
    let mut added_bytes = 0u64;
    if event.kind == "chat.message" {
        let is_inbound_copy = event.by.starts_with("group_bridge:")
            || ["src_group_id", "src_instance_id"].iter().any(|key| {
                event
                    .data
                    .get(*key)
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| !value.is_empty())
            });
        let is_cross_group_source = event
            .data
            .get("dst_group_id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|group_id| !group_id.trim().is_empty());
        if event
            .data
            .get("message_mode")
            .and_then(serde_json::Value::as_str)
            == Some("request_reply")
            && !is_inbound_copy
            && !is_cross_group_source
            && !event.data.contains_key("connect_message")
        {
            let to = string_array_field(&event.data, "to");
            let addresses_chet = event.by != crate::actors::CHET_SERVICE_PRINCIPAL
                && to
                    .iter()
                    .any(|item| item == crate::actors::CHET_SERVICE_PRINCIPAL);
            added_bytes = added_bytes
                .saturating_add(std::mem::size_of::<LocalRequestRecord>() as u64)
                .saturating_add(event.id.len() as u64)
                .saturating_add(event.group_id.len() as u64)
                .saturating_add(event.by.len() as u64)
                .saturating_add(event.ts.len() as u64)
                .saturating_add(to.iter().map(|s| s.len() as u64 + 24).sum::<u64>());
            projection.local_requests.push(LocalRequestRecord {
                id: event.id.clone(),
                group_id: event.group_id.clone(),
                by: event.by.clone(),
                ts: event.ts.clone(),
                position,
                to,
                targets_user: crate::user_requests::targets_user(event),
                addresses_chet,
            });
        }
        if let Some(source_event_id) = event
            .data
            .get("reply_to")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
        {
            let author = if crate::user_requests::closes(event).is_some() {
                "user".to_owned()
            } else {
                connect_reply_author_from_event(event).unwrap_or_else(|| event.by.clone())
            };
            let entry = projection
                .replies
                .entry(source_event_id.to_owned())
                .or_default();
            let author_len = author.len() as u64;
            if let std::collections::hash_map::Entry::Vacant(slot) = entry.entry(author) {
                added_bytes = added_bytes
                    .saturating_add(source_event_id.len() as u64)
                    .saturating_add(author_len)
                    .saturating_add(48);
                slot.insert(position);
            }
        }
    } else if event.kind == "chat.reply_request.cancelled"
        && let Some(source_event_id) = crate::user_requests::closes(event)
        && let std::collections::hash_map::Entry::Vacant(slot) =
            projection.cancellations.entry(source_event_id.to_owned())
    {
        added_bytes = added_bytes
            .saturating_add(source_event_id.len() as u64)
            .saturating_add(32);
        slot.insert(position);
    }
    added_bytes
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
    // IDs and relation keys are duplicated by the lookup maps. A factor of
    // two keeps the cache budget conservative without a second allocation.
    (std::mem::size_of::<Event>() as u64)
        .saturating_add(strings)
        .saturating_add(estimate_map_bytes(&event.data))
        .saturating_mul(2)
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
    Ok(current_with_snapshot(path)?.0)
}

fn current_with_snapshot(path: &Path) -> io::Result<(Arc<RwLock<LedgerIndex>>, Snapshot)> {
    // Capture source identities and committed byte bounds under a short
    // shared lock, then release it before taking the index lock or decoding
    // so appends never wait on disk reads or gzip decompression.
    let snapshot = Snapshot::open(path)?;
    let weight = snapshot.sources.iter().map(|source| source.len).sum();
    let entry = cache::entry(path, weight);
    if entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .sources
        == snapshot.sources
    {
        return Ok((entry, snapshot));
    }
    let mut index = entry
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let snapshot = Snapshot::open(path)?;
    if index.sources != snapshot.sources {
        if !index.sources.is_empty() && snapshot.extends(&index.sources) {
            let offsets = index.offsets.clone();
            match snapshot.visit(&offsets, |event, location| {
                index.push_event(event, location);
                ControlFlow::Continue(())
            }) {
                Ok(next_offsets) => {
                    index.sources = snapshot.sources.clone();
                    index.offsets = next_offsets;
                }
                Err(error) => {
                    *index = LedgerIndex::default();
                    return Err(error);
                }
            }
        } else {
            *index = LedgerIndex::rebuild(&snapshot)?;
            cache::note_rebuild();
        }
    }
    let weight = index
        .sources
        .iter()
        .map(|source| source.len)
        .sum::<u64>()
        .max(index.estimated_bytes());
    drop(index);
    cache::update_weight(path, weight, &entry);
    Ok((entry, snapshot))
}

pub(crate) fn note_append(path: &Path, event: &Event, source: Source, start: u64, end: u64) {
    let Some(cached) = cache::get(path) else {
        return;
    };
    // Never block appends on readers or rebuilds; a missed notification is
    // recovered incrementally from byte offsets on the next query.
    let Ok(mut index) = cached.try_write() else {
        return;
    };
    let Some(active_idx) = index.sources.iter().position(|token| token.path == path) else {
        return;
    };
    if index.sources[active_idx].identity != source.identity {
        return;
    }
    if index.offsets.get(active_idx).copied() != Some(start)
        || index.positions.contains_key(&event.id)
    {
        return;
    }
    index.push_event(
        event.clone(),
        Location {
            source: active_idx,
            offset: start,
            end,
        },
    );
    index.sources[active_idx] = source;
    index.offsets[active_idx] = end;
    let source_bytes: u64 = index.sources.iter().map(|token| token.len).sum();
    let weight = source_bytes.max(index.estimated_bytes());
    drop(index);
    cache::update_weight(path, weight, &cached);
}

pub use cache::Stats;

/// Read-only diagnostics of the shared ledger index cache.
pub fn stats() -> Stats {
    cache::stats()
}

pub(crate) fn invalidate_path(path: &Path) {
    cache::invalidate(path);
}

/// How surely a message is the copy the local cross-group transport delivered,
/// not a manual forward that also names its source: 2 for a current copy,
/// authored `<source group>::<author>`; 1 for a copy from an earlier release,
/// which carries the transport's `cross_group:<source event>:<this group>`
/// client ID; 0 otherwise.
fn relay_rank(event: &Event) -> u8 {
    let field = |key: &str| {
        event
            .data
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
    };
    let (source_group, source_event) = (field("src_group_id"), field("src_event_id"));
    if event.kind != "chat.message" || source_group.is_empty() || source_event.is_empty() {
        return 0;
    }
    if event
        .by
        .strip_prefix(source_group)
        .and_then(|rest| rest.strip_prefix("::"))
        .is_some_and(|author| !author.is_empty())
    {
        2
    } else if field("client_id") == format!("cross_group:{source_event}:{}", event.group_id) {
        1
    } else {
        0
    }
}

// Every reader wants the delivery, so a manual forward naming the same source
// is never indexed. The transport writes its copy first; a later message can
// replace it only by being a current copy where an earlier-release form held,
// so a forward that copies the old client ID cannot hide the delivery.
fn index_relay(relays: &mut HashMap<String, (u8, usize)>, event: &Event, position: usize) {
    let rank = relay_rank(event);
    let Some(source_id) = event
        .data
        .get("src_event_id")
        .and_then(serde_json::Value::as_str)
        .filter(|_| rank > 0)
    else {
        return;
    };
    if relays
        .get(source_id)
        .is_some_and(|&(held_rank, _)| held_rank >= rank)
    {
        return;
    }
    relays.insert(source_id.to_owned(), (rank, position));
}

#[cfg(test)]
pub(crate) fn is_cached(path: &Path) -> bool {
    cache::get(path).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let start = file.metadata().expect("metadata").len();
        file.write_all(&encoded).expect("second event");
        file.sync_data().expect("commit");
        drop(source_lock);
        let end = start + encoded.len() as u64;
        let source = Snapshot::open(&path)
            .expect("snapshot")
            .sources
            .pop()
            .expect("active");
        note_append(&path, &first, source.clone(), start, end);
        assert_eq!(
            crate::ledger::read_all(&path).expect("current index"),
            vec![first, second.clone()]
        );
        note_append(&path, &second, source, start, end);
        let entry = cache::get(&path).expect("cache");
        assert_eq!(
            entry.read().expect("index").sources,
            Snapshot::open(&path).expect("snapshot").sources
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
        let rebuilds_before = stats().index_rebuilds;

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
        assert_eq!(entry.read().expect("index").locations.len(), 1);

        let index = current(&path).expect("caught up");
        assert_eq!(index.read().expect("index").locations.len(), 2);
        assert_eq!(
            crate::ledger::read_all(&path).expect("caught up"),
            vec![first, second]
        );
        let index = index.read().expect("index");
        assert_eq!(
            index.sources,
            Snapshot::open(&path).expect("snapshot").sources
        );
        assert_eq!(stats().index_rebuilds, rebuilds_before);
    }

    #[test]
    fn append_does_not_block_while_index_lock_is_held_and_catches_up_without_rebuild() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        let third = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");
        let entry = current(&path).expect("warm index");
        let rebuilds_before = stats().index_rebuilds;

        let reader_guard = entry.read().expect("read lock");
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let writer_path = path.clone();
        let writer_event = second.clone();
        let writer = std::thread::spawn(move || {
            tx.send(crate::ledger::append(&writer_path, &writer_event))
                .expect("send append result");
        });
        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("append must not block on index read lock")
            .expect("append second");
        writer.join().expect("join writer");
        drop(reader_guard);

        let writer_guard = entry.write().expect("write lock");
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let writer_path = path.clone();
        let writer_event = third.clone();
        let writer = std::thread::spawn(move || {
            tx.send(crate::ledger::append(&writer_path, &writer_event))
                .expect("send append result");
        });
        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("append must not block on index write lock")
            .expect("append third");
        writer.join().expect("join writer");
        drop(writer_guard);

        assert_eq!(
            crate::ledger::read_all(&path).expect("caught up"),
            vec![first, second, third]
        );
        assert_eq!(
            stats().index_rebuilds,
            rebuilds_before,
            "missed append notifications must catch up incrementally without a full rebuild"
        );
    }

    #[test]
    fn concurrent_cold_read_and_append_do_not_duplicate_the_committed_event() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");
        let entry = current(&path).expect("warm index");
        let rebuilds_before = stats().index_rebuilds;
        let start = std::fs::metadata(&path).expect("metadata").len();

        // Hold the index write lock so the append's note_append try_write
        // misses; the append still commits to the file.
        let index_guard = entry.write().expect("hold index lock");
        let writer_path = path.clone();
        let writer_event = second.clone();
        let writer = std::thread::spawn(move || crate::ledger::append(&writer_path, &writer_event));
        writer.join().expect("writer thread").expect("append");
        drop(index_guard);
        let end = std::fs::metadata(&path).expect("metadata").len();

        // The missed notification is recovered by incremental catch-up from
        // the byte offsets, not a rebuild, and the committed event appears
        // exactly once.
        assert_eq!(
            crate::ledger::read_all(&path).expect("caught up"),
            vec![first.clone(), second.clone()]
        );
        assert_eq!(
            stats().index_rebuilds,
            rebuilds_before,
            "missed append notifications must catch up incrementally without a full rebuild"
        );

        // Replay the delayed notification with the append's exact offsets:
        // the committed event must not be indexed a second time.
        let source = Snapshot::open(&path)
            .expect("snapshot")
            .sources
            .pop()
            .expect("active");
        note_append(&path, &second, source, start, end);
        assert_eq!(
            crate::ledger::read_all(&path).expect("replayed notification"),
            vec![first, second]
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
    fn warm_projections_and_recent_lookups_do_zero_ledger_reads() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let mut req = Event::new("chat.message", "g_zero");
        req.by = "peer1".into();
        req.data = serde_json::json!({
            "to": ["peer2", "user"],
            "message_mode": "request_reply",
            "client_id": "cid-1",
            "text": "please check"
        })
        .as_object()
        .cloned()
        .expect("data");
        crate::ledger::append(&path, &req).expect("append request");

        let mut relay = Event::new("chat.message", "g_zero");
        relay.by = "g_src::user".into();
        relay.data = serde_json::json!({
            "src_group_id": "g_src",
            "src_event_id": "src-1",
            "text": "relayed"
        })
        .as_object()
        .cloned()
        .expect("data");
        crate::ledger::append(&path, &relay).expect("append relay");

        // Warm the index once.
        let _ = current(&path).expect("warm index");
        let decoded_before = crate::ledger::snapshot::decoded_records();

        let activity_len = inspect_activity(&path, |entries, _| entries.len()).expect("activity");
        assert_eq!(activity_len, 2);
        let req_len =
            inspect_request_status(&path, |proj, _, _| proj.local_requests.len()).expect("req");
        assert_eq!(req_len, 1);
        assert_eq!(
            find_event(&path, &req.id)
                .expect("find_event")
                .map(|e| e.id),
            Some(req.id.clone())
        );
        assert_eq!(
            find_idempotent(&path, "chat.message", "peer1", "cid-1")
                .expect("find_idempotent")
                .map(|e| e.id),
            Some(req.id.clone())
        );
        assert_eq!(
            find_relay(&path, "src-1")
                .expect("find_relay")
                .map(|e| e.id),
            Some(relay.id.clone())
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records(),
            decoded_before,
            "warm projections and recent lookups must perform zero ledger reads"
        );

        // Exceed the bounded LRU capacity and verify targeted fallback + re-promotion.
        for i in 0..(MAX_CACHED_EVENTS + 16) {
            let mut filler = Event::new("chat.message", "g_zero");
            filler.by = "peer2".into();
            filler.data.insert("text".into(), format!("msg-{i}").into());
            crate::ledger::append(&path, &filler).expect("append filler");
        }
        let before_evicted_lookup = crate::ledger::snapshot::decoded_records();
        assert_eq!(
            find_event(&path, &req.id)
                .expect("evicted find_event")
                .map(|e| e.id),
            Some(req.id.clone())
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records(),
            before_evicted_lookup + 1,
            "LRU miss should decode only the targeted record"
        );
        let after_promote = crate::ledger::snapshot::decoded_records();
        assert_eq!(
            find_event(&path, &req.id)
                .expect("promoted find_event")
                .map(|e| e.id),
            Some(req.id)
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records(),
            after_promote,
            "re-promoted event should serve from LRU with zero reads"
        );
    }

    #[test]
    fn projections_match_across_cold_rebuild_note_append_and_tail_catch_up() {
        use std::io::Write;

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");

        let mut actor_add = Event::new("actor.add", "g_proj");
        actor_add.data = serde_json::json!({"actor": {"id": "peer1"}})
            .as_object()
            .cloned()
            .expect("actor.add");
        crate::ledger::append(&path, &actor_add).expect("append actor_add");
        let _ = current(&path).expect("warm index");

        // Event 2 via live note_append: request_reply chat.message.
        let mut req = Event::new("chat.message", "g_proj");
        req.by = "peer1".into();
        req.data = serde_json::json!({
            "to": ["peer2", "user"],
            "message_mode": "request_reply"
        })
        .as_object()
        .cloned()
        .expect("req");
        crate::ledger::append(&path, &req).expect("append req via note_append");

        // Event 3 via raw tail append (bypasses note_append to test incremental catch-up).
        let mut reply = Event::new("chat.message", "g_proj");
        reply.by = "peer2".into();
        reply.data = serde_json::json!({"reply_to": req.id, "to": ["peer1"]})
            .as_object()
            .cloned()
            .expect("reply");
        let mut encoded = serde_json::to_vec(&reply).expect("encode reply");
        encoded.push(b'\n');
        let writer = crate::ledger::acquire_writer_lock(&path).expect("writer lock");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open");
        file.write_all(&encoded).expect("write raw tail");
        file.sync_data().expect("sync");
        drop(writer);

        // Event 4 via raw tail append: automation system.notify.
        let mut notify = Event::new("system.notify", "g_proj");
        notify.by = "system".into();
        notify.data = serde_json::json!({
            "kind": "automation",
            "target_actor_id": "peer1",
            "context": {"run_kind": "scheduled"}
        })
        .as_object()
        .cloned()
        .expect("notify");
        let mut encoded = serde_json::to_vec(&notify).expect("encode notify");
        encoded.push(b'\n');
        let writer = crate::ledger::acquire_writer_lock(&path).expect("writer lock");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open");
        file.write_all(&encoded).expect("write raw tail");
        file.sync_data().expect("sync");
        drop(writer);

        let warm_activity =
            inspect_activity(&path, |entries, gens| (entries.to_vec(), gens.clone()))
                .expect("warm activity");
        let warm_requests = inspect_request_status(&path, |proj, pos, gens| {
            (proj.clone(), pos.clone(), gens.clone())
        })
        .expect("warm requests");

        cache::invalidate(&path);

        let cold_activity =
            inspect_activity(&path, |entries, gens| (entries.to_vec(), gens.clone()))
                .expect("cold activity");
        let cold_requests = inspect_request_status(&path, |proj, pos, gens| {
            (proj.clone(), pos.clone(), gens.clone())
        })
        .expect("cold requests");

        assert_eq!(warm_activity, cold_activity);
        assert_eq!(warm_requests, cold_requests);
    }
}
