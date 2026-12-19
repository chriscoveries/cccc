use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::ledger::snapshot::Snapshot;

use super::compact::{PositionIndex, hash_client_key};
use super::{
    ActivityProjection, LedgerIndex, StatusProjection, current, current_with_snapshot,
    estimate_event_bytes,
};

pub(crate) fn read_all(path: &Path) -> io::Result<Vec<Event>> {
    let (_, snapshot) = current_with_snapshot(path)?;
    let mut events = Vec::new();
    snapshot.visit(&[], |event, _| {
        events.push(event);
        ControlFlow::Continue(())
    })?;
    Ok(events)
}

pub(crate) fn events_after(path: &Path, event_id: &str, limit: usize) -> io::Result<Vec<Event>> {
    let (entry, snapshot) = current_with_snapshot(path)?;
    let (positions_and_locs, mut resolved) = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(start) = index.positions.get(event_id) else {
            return Ok(Vec::new());
        };
        let begin = start.saturating_add(1);
        let end = begin.saturating_add(limit).min(index.locations.len());
        let mut resolved = Vec::with_capacity(end.saturating_sub(begin));
        let mut missing = Vec::new();
        for position in begin..end {
            if let Some(event) = index.events_lru.peek(position) {
                resolved.push(Some(event));
            } else {
                let slot = resolved.len();
                resolved.push(None);
                missing.push((slot, position, index.locations[position].to_location()));
            }
        }
        (missing, resolved)
    };
    if !positions_and_locs.is_empty() {
        let locs: Vec<_> = positions_and_locs.iter().map(|(_, _, loc)| *loc).collect();
        let fetched = snapshot.events(&locs)?;
        let mut promote = Vec::with_capacity(fetched.len());
        for ((slot, position, location), event) in positions_and_locs.into_iter().zip(fetched) {
            promote.push((position, location, event.clone()));
            resolved[slot] = Some(event);
        }
        if let Ok(mut index) = entry.try_write() {
            for (position, location, event) in promote {
                if index.locations.get(position).map(|l| l.to_location()) == Some(location) {
                    let bytes = estimate_event_bytes(&event);
                    index.events_lru.insert(position, event, bytes);
                }
            }
        }
    }
    Ok(resolved.into_iter().flatten().collect())
}

pub(crate) fn events_at_positions(
    path: &Path,
    positions: &[usize],
) -> io::Result<HashMap<usize, Event>> {
    if positions.is_empty() {
        return Ok(HashMap::new());
    }
    let mut unique: Vec<usize> = positions.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let (entry, snapshot) = current_with_snapshot(path)?;
    let mut resolved = HashMap::with_capacity(unique.len());
    let mut missing = Vec::new();
    {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for position in unique {
            if let Some(event) = index.events_lru.peek(position) {
                resolved.insert(position, event);
            } else if let Some(&loc) = index.locations.get(position) {
                missing.push((position, loc.to_location()));
            }
        }
    }
    if !missing.is_empty() {
        let locs: Vec<_> = missing.iter().map(|(_, loc)| *loc).collect();
        let fetched = snapshot.events(&locs)?;
        let mut promote = Vec::with_capacity(fetched.len());
        for ((position, location), event) in missing.into_iter().zip(fetched) {
            promote.push((position, location, event.clone()));
            resolved.insert(position, event);
        }
        if let Ok(mut index) = entry.try_write() {
            for (position, location, event) in promote {
                if index.locations.get(position).map(|l| l.to_location()) == Some(location) {
                    let bytes = estimate_event_bytes(&event);
                    index.events_lru.insert(position, event, bytes);
                }
            }
        }
    }
    Ok(resolved)
}

pub(crate) fn prefix_candidates(path: &Path, from: usize, prefix: &str) -> io::Result<Vec<Event>> {
    let entry = current(path)?;
    let matched = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index.positions.prefix_positions(from, prefix)
    };
    if matched.is_empty() {
        return Ok(Vec::new());
    }
    let mut fetched = events_at_positions(path, &matched)?;
    Ok(matched
        .into_iter()
        .filter_map(|pos| fetched.remove(&pos))
        .collect())
}

pub(crate) fn inspect<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let (_, snapshot) = current_with_snapshot(path)?;
    let mut events = Vec::new();
    snapshot.visit(&[], |event, _| {
        events.push(event);
        ControlFlow::Continue(())
    })?;
    let positions: HashMap<String, usize> = events
        .iter()
        .enumerate()
        .map(|(pos, event)| (event.id.clone(), pos))
        .collect();
    Ok(inspect(&events, &positions))
}

pub(crate) fn inspect_status<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let (entry, snapshot) = current_with_snapshot(path)?;
    let mut events = Vec::new();
    snapshot.visit(&[], |event, _| {
        events.push(event);
        ControlFlow::Continue(())
    })?;
    let positions: HashMap<String, usize> = events
        .iter()
        .enumerate()
        .map(|(pos, event)| (event.id.clone(), pos))
        .collect();
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&events, &positions, &index.actor_generations))
}

pub(crate) fn inspect_activity<T>(
    path: &Path,
    inspect: impl FnOnce(&ActivityProjection, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&index.activity, &index.actor_generations))
}

pub(crate) fn inspect_status_projection<T>(
    path: &Path,
    inspect: impl FnOnce(&StatusProjection, &PositionIndex, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(
        &index.status,
        &index.positions,
        &index.actor_generations,
    ))
}

pub(crate) fn inspect_positions_and_generations<T>(
    path: &Path,
    inspect: impl FnOnce(&PositionIndex, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&index.positions, &index.actor_generations))
}

pub(crate) fn has_retired_receipt(path: &Path, source_event_id: &str) -> io::Result<bool> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(index
        .status
        .has_retired_receipt(&index.positions, source_event_id))
}

fn event_at_position(
    path: &Path,
    entry: &Arc<RwLock<LedgerIndex>>,
    position: usize,
) -> io::Result<Option<Event>> {
    let (location, expected_sources) = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(event) = index.events_lru.peek(position) {
            return Ok(Some(event));
        }
        let Some(&loc) = index.locations.get(position) else {
            return Ok(None);
        };
        (loc.to_location(), index.sources.clone())
    };
    let snapshot = Snapshot::open(path)?;
    if !snapshot.extends(&expected_sources) {
        let (refreshed, fresh_snapshot) = current_with_snapshot(path)?;
        let location = {
            let index = refreshed
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(event) = index.events_lru.peek(position) {
                return Ok(Some(event));
            }
            let Some(&loc) = index.locations.get(position) else {
                return Ok(None);
            };
            loc.to_location()
        };
        let Some(event) = fresh_snapshot.events(&[location])?.pop() else {
            return Ok(None);
        };
        if let Ok(mut index) = refreshed.try_write()
            && index.locations.get(position).map(|l| l.to_location()) == Some(location)
        {
            let bytes = estimate_event_bytes(&event);
            index.events_lru.insert(position, event.clone(), bytes);
        }
        return Ok(Some(event));
    }
    let Some(event) = snapshot.events(&[location])?.pop() else {
        return Ok(None);
    };
    if let Ok(mut index) = entry.try_write()
        && index.locations.get(position).map(|l| l.to_location()) == Some(location)
    {
        let bytes = estimate_event_bytes(&event);
        index.events_lru.insert(position, event.clone(), bytes);
    }
    Ok(Some(event))
}

pub(crate) fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    let entry = current(path)?;
    let position = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index.positions.get(event_id)
    };
    let Some(position) = position else {
        return Ok(None);
    };
    event_at_position(path, &entry, position)
}

pub(crate) fn find_idempotent(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    let entry = current(path)?;
    let hash = hash_client_key(kind, by, client_id);
    let position = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index.client_ids.get(&hash).map(|&pos| pos as usize)
    };
    let Some(position) = position else {
        return Ok(None);
    };
    if let Some(event) = event_at_position(path, &entry, position)? {
        if event.kind == kind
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
    let snapshot = Snapshot::open(path)?;
    let mut found = None;
    snapshot.visit(&[], |event, _| {
        if event.kind == kind
            && event.by == by
            && event
                .data
                .get("client_id")
                .and_then(serde_json::Value::as_str)
                == Some(client_id)
        {
            found = Some(event);
        }
        ControlFlow::Continue(())
    })?;
    Ok(found)
}

pub(crate) fn find_relay(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    let entry = current(path)?;
    let position = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index
            .relays
            .get(source_event_id)
            .map(|&(_, position)| position)
    };
    let Some(position) = position else {
        return Ok(None);
    };
    event_at_position(path, &entry, position)
}
