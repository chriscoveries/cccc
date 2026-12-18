use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::ledger::snapshot::Snapshot;

use super::{
    ActivityEntry, LedgerIndex, RequestStatusProjection, current, current_with_snapshot,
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
        let Some(start) = index.positions.get(event_id).copied() else {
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
                missing.push((slot, position, index.locations[position]));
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
                if index.locations.get(position) == Some(&location) {
                    index.events_lru.insert(position, event);
                }
            }
        }
    }
    Ok(resolved.into_iter().flatten().collect())
}

pub(crate) fn inspect<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let (entry, snapshot) = current_with_snapshot(path)?;
    let mut events = Vec::new();
    snapshot.visit(&[], |event, _| {
        events.push(event);
        ControlFlow::Continue(())
    })?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&events, &index.positions))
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
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&events, &index.positions, &index.actor_generations))
}

pub(crate) fn inspect_activity<T>(
    path: &Path,
    inspect: impl FnOnce(&[ActivityEntry], &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&index.activity_entries, &index.actor_generations))
}

pub(crate) fn inspect_request_status<T>(
    path: &Path,
    inspect: impl FnOnce(
        &RequestStatusProjection,
        &HashMap<String, usize>,
        &HashMap<String, usize>,
    ) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(
        &index.request_status,
        &index.positions,
        &index.actor_generations,
    ))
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
        let Some(location) = index.locations.get(position).copied() else {
            return Ok(None);
        };
        (location, index.sources.clone())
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
            let Some(location) = index.locations.get(position).copied() else {
                return Ok(None);
            };
            location
        };
        let Some(event) = fresh_snapshot.events(&[location])?.pop() else {
            return Ok(None);
        };
        if let Ok(mut index) = refreshed.try_write()
            && index.locations.get(position) == Some(&location)
        {
            index.events_lru.insert(position, event.clone());
        }
        return Ok(Some(event));
    }
    let Some(event) = snapshot.events(&[location])?.pop() else {
        return Ok(None);
    };
    if let Ok(mut index) = entry.try_write()
        && index.locations.get(position) == Some(&location)
    {
        index.events_lru.insert(position, event.clone());
    }
    Ok(Some(event))
}

pub(crate) fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    let entry = current(path)?;
    let position = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index.positions.get(event_id).copied()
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
    let key = (kind.to_owned(), by.to_owned(), client_id.to_owned());
    let position = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index.client_ids.get(&key).copied()
    };
    let Some(position) = position else {
        return Ok(None);
    };
    event_at_position(path, &entry, position)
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
