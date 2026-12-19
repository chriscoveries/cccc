use cccc_contracts::Event;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::ledger::snapshot::{Location, Snapshot, Source};

mod cache;
mod compact;
mod queries;
mod status_projection;
pub use compact::{ActivityEntry, ActivityKind, ActivityProjection, PositionIndex, StringPool};
pub(crate) use queries::{
    events_after, events_at_positions, find_event, find_idempotent, find_relay,
    has_retired_receipt, inspect, inspect_activity, inspect_positions_and_generations,
    inspect_status, inspect_status_projection, prefix_candidates, read_all,
};
pub use status_projection::{CompactPairs, LocalRequestRecord, StatusProjection};

#[cfg(test)]
use compact::MAX_CACHED_EVENTS;
use compact::{CompactLocation, EventLru, SMALL_REBUILD_LRU_BYTES, hash_client_key};

#[derive(Default)]
struct LedgerIndex {
    sources: Vec<Source>,
    offsets: Vec<u64>,
    locations: Vec<CompactLocation>,
    positions: PositionIndex,
    client_ids: HashMap<u64, u32>,
    relays: HashMap<String, (u8, usize)>,
    actor_generations: HashMap<String, usize>,
    activity: ActivityProjection,
    status: StatusProjection,
    events_lru: EventLru,
    projection_bytes: u64,
}

impl LedgerIndex {
    fn rebuild(snapshot: &Snapshot) -> io::Result<Self> {
        let total_bytes: u64 = snapshot.sources.iter().map(|s| s.len).sum();
        let est = ((total_bytes / 256) as usize).min(250_000);
        let mut index = Self {
            locations: Vec::with_capacity(est),
            positions: PositionIndex::with_capacity(est),
            activity: ActivityProjection::with_capacity(est),
            ..Self::default()
        };
        let cache_events = total_bytes <= SMALL_REBUILD_LRU_BYTES;
        let offsets = snapshot.visit(&[], |event, location| {
            index.push_event(event, location, cache_events);
            ControlFlow::Continue(())
        })?;
        index.sources = snapshot.sources.clone();
        index.offsets = offsets;
        index.shrink_to_fit();
        Ok(index)
    }

    /// Read the committed tail past this index's offsets and apply it only
    /// after the whole read succeeded. Another query may already hold this
    /// shared index after its fast-path check, so a failed read must leave
    /// every published event in place; the next query retries.
    fn catch_up(&mut self, snapshot: &Snapshot) -> io::Result<()> {
        let mut tail = Vec::new();
        let offsets = snapshot.visit(&self.offsets, |event, location| {
            tail.push((event, location));
            ControlFlow::Continue(())
        })?;
        for (event, location) in tail {
            self.push_event(event, location, true);
        }
        self.sources = snapshot.sources.clone();
        self.offsets = offsets;
        Ok(())
    }

    fn shrink_to_fit(&mut self) {
        self.locations.shrink_to_fit();
        self.positions.shrink_to_fit();
        self.client_ids.shrink_to_fit();
        self.relays.shrink_to_fit();
        self.activity.shrink_to_fit();
        self.status.shrink_to_fit();
    }

    fn estimated_bytes(&self) -> u64 {
        self.projection_bytes
            .saturating_add(self.events_lru.estimated_bytes)
    }

    fn push_event(&mut self, event: Event, location: Location, cache_event: bool) {
        let position = self.locations.len();
        self.locations
            .push(CompactLocation::from_location(location));
        let mut added_bytes = (std::mem::size_of::<CompactLocation>() as u64)
            .saturating_add(self.positions.push(&event.id, position));
        if let Some(client_id) = event
            .data
            .get("client_id")
            .and_then(serde_json::Value::as_str)
        {
            let hash = hash_client_key(&event.kind, &event.by, client_id);
            if self.client_ids.insert(hash, position as u32).is_none() {
                added_bytes = added_bytes.saturating_add(16);
            }
        }
        index_relay(&mut self.relays, &event, position);
        index_actor_generation(&event, position, &mut self.actor_generations);
        added_bytes =
            added_bytes.saturating_add(index_activity(&event, position, &mut self.activity));
        added_bytes = added_bytes.saturating_add(index_status(
            &event,
            position,
            &self.positions,
            &mut self.status,
        ));
        self.projection_bytes = self.projection_bytes.saturating_add(added_bytes);
        if cache_event {
            let bytes = estimate_event_bytes(&event);
            self.events_lru.insert(position, event, bytes);
        }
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

fn intern_to_tokens(
    data: &serde_json::Map<String, serde_json::Value>,
    pool: &mut StringPool,
    to_pool: &mut Vec<u32>,
) -> (u32, u16) {
    let start = to_pool.len() as u32;
    if let Some(items) = data.get("to").and_then(serde_json::Value::as_array) {
        for item in items.iter().filter_map(serde_json::Value::as_str) {
            if to_pool.len() - start as usize >= u16::MAX as usize {
                break;
            }
            let sym = pool.intern(item);
            to_pool.push(sym);
        }
    }
    (start, (to_pool.len() - start as usize) as u16)
}

fn index_activity(event: &Event, position: usize, projection: &mut ActivityProjection) -> u64 {
    match event.kind.as_str() {
        "chat.message" => {
            let by = projection.pool.intern(&event.by);
            let (to_start, to_len) =
                intern_to_tokens(&event.data, &mut projection.pool, &mut projection.to_pool);
            let (ts_start, ts_len) = projection.push_ts(&event.ts);
            projection.entries.push(ActivityEntry {
                position: position as u32,
                ts_start,
                ts_len,
                kind: ActivityKind::ChatMessage {
                    by,
                    to_start,
                    to_len,
                },
            });
            (std::mem::size_of::<ActivityEntry>() as u64)
                .saturating_add(ts_len as u64)
                .saturating_add((to_len as u64) * 4)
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
                let target = projection.pool.intern(target_actor_id);
                let (ts_start, ts_len) = projection.push_ts(&event.ts);
                projection.entries.push(ActivityEntry {
                    position: position as u32,
                    ts_start,
                    ts_len,
                    kind: ActivityKind::ScheduledNotice {
                        target_actor_id: target,
                    },
                });
                (std::mem::size_of::<ActivityEntry>() as u64).saturating_add(ts_len as u64)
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

fn index_status(
    event: &Event,
    position: usize,
    positions: &PositionIndex,
    projection: &mut StatusProjection,
) -> u64 {
    let mut added_bytes = 0u64;
    let pos32 = position as u32;
    projection.foreman_tenures.note(event, position);
    if event.kind == "group.create"
        && event.data.get("imported") == Some(&serde_json::Value::Bool(true))
    {
        projection.latest_imported_position = Some(position);
    }
    if event.kind == "actor.add"
        && let Some(actor_id) = event
            .data
            .get("actor")
            .and_then(serde_json::Value::as_object)
            .and_then(|actor| actor.get("id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|actor_id| !actor_id.is_empty())
    {
        if let Some(recorded) = event
            .data
            .get("actor")
            .and_then(|actor| serde_json::from_value::<cccc_contracts::Actor>(actor.clone()).ok())
            && recorded.id == actor_id
        {
            projection.actor_generation_identities.insert(
                actor_id.to_owned(),
                crate::actors::generation_identity(&recorded),
            );
        } else {
            projection.actor_generation_identities.remove(actor_id);
        }
    }
    if crate::group_bridge_retirement::is_retired_receipt(event)
        && let Some(source_id) = event
            .data
            .get("source_event_id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty())
    {
        let key = projection.key_for_insert(positions, source_id);
        if projection.retired_receipts.insert(key) {
            added_bytes = added_bytes.saturating_add(8);
        }
    }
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
            let group_id = projection.pool.intern(&event.group_id);
            let by = projection.pool.intern(&event.by);
            let (to_start, to_len) =
                intern_to_tokens(&event.data, &mut projection.pool, &mut projection.to_pool);
            let (ts_start, ts_len) = projection.push_ts(&event.ts);
            let addresses_chet = event.by != crate::actors::CHET_SERVICE_PRINCIPAL
                && projection
                    .to_tokens(to_start, to_len)
                    .any(|item| item == crate::actors::CHET_SERVICE_PRINCIPAL);
            added_bytes = added_bytes
                .saturating_add(std::mem::size_of::<LocalRequestRecord>() as u64)
                .saturating_add(ts_len as u64)
                .saturating_add((to_len as u64) * 4);
            projection.local_requests.push(LocalRequestRecord {
                position: pos32,
                group_id,
                by,
                ts_start,
                ts_len,
                to_start,
                to_len,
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
            let author_sym = if crate::user_requests::closes(event).is_some() {
                projection.pool.intern("user")
            } else if let Some(connect_author) = connect_reply_author_from_event(event) {
                projection.pool.intern(&connect_author)
            } else {
                projection.pool.intern(&event.by)
            };
            let key = projection.key_for_insert(positions, source_event_id);
            match projection.replies.entry(key) {
                Entry::Vacant(slot) => {
                    slot.insert(CompactPairs::One(author_sym, pos32));
                    added_bytes = added_bytes.saturating_add(24);
                }
                Entry::Occupied(mut slot) => {
                    added_bytes =
                        added_bytes.saturating_add(slot.get_mut().insert_first(author_sym, pos32));
                }
            }
        }
    } else if event.kind == "chat.reply_request.cancelled"
        && let Some(source_event_id) = crate::user_requests::closes(event)
    {
        let key = projection.key_for_insert(positions, source_event_id);
        if let std::collections::hash_map::Entry::Vacant(slot) = projection.cancellations.entry(key)
        {
            slot.insert(pos32);
            added_bytes = added_bytes.saturating_add(12);
        }
    } else if event.kind == "runtime.delivery"
        && let (Some(source_event_id), Some(actor_id), Some(_state)) = (
            event
                .data
                .get("source_event_id")
                .and_then(serde_json::Value::as_str),
            event
                .data
                .get("actor_id")
                .and_then(serde_json::Value::as_str),
            event.data.get("state").and_then(serde_json::Value::as_str),
        )
    {
        let actor_sym = projection.pool.intern(actor_id);
        let key = projection.key_for_insert(positions, source_event_id);
        match projection.deliveries.entry(key) {
            Entry::Vacant(slot) => {
                slot.insert(CompactPairs::One(actor_sym, pos32));
                added_bytes = added_bytes.saturating_add(24);
            }
            Entry::Occupied(mut slot) => {
                added_bytes =
                    added_bytes.saturating_add(slot.get_mut().upsert_latest(actor_sym, pos32));
            }
        }
    } else if event.kind == "chat.cross_group_receipt"
        && event.by == "system"
        && event
            .data
            .get("transport")
            .and_then(serde_json::Value::as_str)
            == Some("connect")
        && let Some(source_event_id) = event
            .data
            .get("source_event_id")
            .and_then(serde_json::Value::as_str)
    {
        let key = projection.key_for_insert(positions, source_event_id);
        if projection.connect_receipts.insert(key, pos32).is_none() {
            added_bytes = added_bytes.saturating_add(12);
        }
    } else if event
        .kind
        .strip_prefix("web_model.browser_delivery.")
        .is_some_and(|state| {
            matches!(
                state,
                "submitting" | "submitted" | "bound" | "pending" | "ambiguous" | "failed"
            )
        })
    {
        let mut any_listed = false;
        if let Some(ids) = event
            .data
            .get("event_ids")
            .and_then(serde_json::Value::as_array)
        {
            for id in ids
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
            {
                any_listed = true;
                let key = projection.key_for_insert(positions, id);
                if projection.web_model_deliveries.insert(key, pos32).is_none() {
                    added_bytes = added_bytes.saturating_add(12);
                }
            }
        }
        if !any_listed
            && let Some(trigger) = event
                .data
                .get("trigger_event_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
        {
            let key = projection.key_for_insert(positions, trigger);
            if projection.web_model_deliveries.insert(key, pos32).is_none() {
                added_bytes = added_bytes.saturating_add(12);
            }
        }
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
            index.catch_up(&snapshot)?;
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
        true,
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

    /// Append from another thread and fail, rather than hang, if the append
    /// waits for an index lock the caller holds. A timeout panics while the
    /// caller still holds its guard; unwinding releases it.
    fn append_without_waiting(path: &Path, event: &Event) {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let writer_path = path.to_path_buf();
        let writer_event = event.clone();
        let writer = std::thread::spawn(move || {
            tx.send(crate::ledger::append(&writer_path, &writer_event))
                .expect("send append result");
        });
        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("append must not wait for an index lock")
            .expect("append");
        writer.join().expect("writer thread");
    }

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

        // Decoding is counted per thread, so parallel tests cannot disturb it.
        let decoded = crate::ledger::snapshot::decoded_records();
        let index = current(&path).expect("caught up");
        let index = index.read().expect("index");
        assert_eq!(index.locations.len(), 2);
        assert_eq!(index.positions.id_at(0), first.id);
        assert_eq!(index.positions.id_at(1), second.id);
        assert_eq!(
            index.sources,
            Snapshot::open(&path).expect("snapshot").sources
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records() - decoded,
            1,
            "only the unnotified record is read"
        );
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
        let decoded = crate::ledger::snapshot::decoded_records();

        let reader_guard = entry.read().expect("read lock");
        append_without_waiting(&path, &second);
        drop(reader_guard);

        let writer_guard = entry.write().expect("write lock");
        append_without_waiting(&path, &third);
        drop(writer_guard);

        assert_eq!(
            crate::ledger::read_all(&path).expect("caught up"),
            vec![first, second, third]
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records() - decoded,
            2,
            "missed append notifications must catch up incrementally without a full rebuild"
        );
    }

    #[test]
    fn a_missed_notification_is_caught_up_once_and_a_late_replay_is_ignored() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");
        let entry = current(&path).expect("warm index");
        let decoded = crate::ledger::snapshot::decoded_records();
        let start = std::fs::metadata(&path).expect("metadata").len();

        // Hold the index write lock so the append's note_append try_write
        // misses; the append still commits to the file.
        let index_guard = entry.write().expect("hold index lock");
        append_without_waiting(&path, &second);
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
            crate::ledger::snapshot::decoded_records() - decoded,
            1,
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
    fn a_failed_catch_up_leaves_the_published_index_unchanged() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let sealed = Event::new("chat.message", "g_fixture");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &sealed).expect("sealed event");
        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments");
        let archive = segments.join("ledger.0001.jsonl");
        std::fs::rename(&path, &archive).expect("rotate");
        crate::ledger::append(&path, &first).expect("first event");
        let entry = current(&path).expect("warm index");
        {
            // A held reader makes the append's notification miss, as a query
            // in progress would, so the next query has a tail to catch up.
            let _reader = entry.read().expect("index");
            append_without_waiting(&path, &second);
        }
        let snapshot = Snapshot::open(&path).expect("snapshot");
        assert!(snapshot.extends(&entry.read().expect("index").sources));

        // Replace the archive with an identical copy: same bytes, new file.
        let copy = segments.join("ledger.0001.tmp");
        std::fs::copy(&archive, &copy).expect("copy archive");
        std::fs::rename(&copy, &archive).expect("replace archive");
        let published = |index: &LedgerIndex| {
            (
                index.locations.clone(),
                index.positions.clone(),
                index.sources.clone(),
                index.offsets.clone(),
            )
        };
        let before = published(&entry.read().expect("index"));
        let error = entry
            .write()
            .expect("index")
            .catch_up(&snapshot)
            .expect_err("the archive changed after the snapshot");
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(published(&entry.read().expect("index")), before);
        assert_eq!(before.0.len(), 2);
        assert_eq!(before.1.id_at(0), sealed.id);
        assert_eq!(before.1.id_at(1), first.id);

        // The next query sees a different archive, rebuilds, and finds each
        // event once.
        assert_eq!(
            crate::ledger::read_all(&path).expect("recovered"),
            vec![sealed, first, second]
        );
    }

    #[test]
    fn a_rebuild_reads_only_the_prefix_its_snapshot_captured() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        let second = Event::new("chat.message", "g_fixture");
        crate::ledger::append(&path, &first).expect("first event");

        // A cold read captures its snapshot, then an append commits before the
        // read decodes. The rebuild keeps to the captured prefix, and a later
        // catch-up reads the new event exactly once.
        let snapshot = Snapshot::open(&path).expect("snapshot");
        crate::ledger::append(&path, &second).expect("second event");
        let mut index = LedgerIndex::rebuild(&snapshot).expect("rebuild");
        assert_eq!(index.locations.len(), 1);
        assert_eq!(index.positions.id_at(0), first.id);
        assert_eq!(index.offsets, vec![snapshot.sources[0].len]);

        let decoded = crate::ledger::snapshot::decoded_records();
        index
            .catch_up(&Snapshot::open(&path).expect("later snapshot"))
            .expect("catch up");
        assert_eq!(crate::ledger::snapshot::decoded_records() - decoded, 1);
        assert_eq!(index.locations.len(), 2);
        assert_eq!(index.positions.id_at(0), first.id);
        assert_eq!(index.positions.id_at(1), second.id);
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
    fn warm_projections_and_targeted_lookups_do_zero_ledger_reads() {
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

        let _ = current(&path).expect("warm index");
        let decoded_before = crate::ledger::snapshot::decoded_records();

        let activity_len = inspect_activity(&path, |proj, _| proj.entries.len()).expect("activity");
        assert_eq!(activity_len, 1);
        let req_len =
            inspect_status_projection(&path, |proj, _, _| proj.local_requests.len()).expect("req");
        assert_eq!(req_len, 1);
        assert!(!has_retired_receipt(&path, &req.id).expect("retired"));
        assert_eq!(
            find_event(&path, &req.id)
                .expect("find_event")
                .map(|e| e.id),
            Some(req.id.clone())
        );
        assert_eq!(events_at_positions(&path, &[0]).expect("at_pos").len(), 1);
        assert_eq!(
            crate::ledger::snapshot::decoded_records(),
            decoded_before,
            "warm projections and recent lookups must perform zero ledger reads"
        );

        for i in 0..(MAX_CACHED_EVENTS + 16) {
            let mut filler = Event::new("chat.message", "g_zero");
            filler.by = "peer2".into();
            filler.data.insert("text".into(), format!("msg-{i}").into());
            crate::ledger::append(&path, &filler).expect("append filler");
        }
        let before_evicted = crate::ledger::snapshot::decoded_records();
        assert_eq!(
            find_event(&path, &req.id).expect("evicted").map(|e| e.id),
            Some(req.id.clone())
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records(),
            before_evicted + 1,
            "LRU miss should decode only the targeted record"
        );
        let after_promote = crate::ledger::snapshot::decoded_records();
        assert_eq!(
            find_event(&path, &req.id).expect("promoted").map(|e| e.id),
            Some(req.id)
        );
        assert_eq!(
            crate::ledger::snapshot::decoded_records(),
            after_promote,
            "re-promoted event should serve from LRU with zero reads"
        );
    }
}
