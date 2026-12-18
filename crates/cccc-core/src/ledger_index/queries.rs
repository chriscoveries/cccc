use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::ledger::snapshot::Snapshot;

use super::{
    ActivityProjection, LedgerIndex, StatusProjection, current, current_with_snapshot,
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
            } else if let Some(&location) = index.locations.get(position) {
                missing.push((position, location));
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
                if index.locations.get(position) == Some(&location) {
                    index.events_lru.insert(position, event);
                }
            }
        }
    }
    Ok(resolved)
}

pub(crate) fn prefix_candidates(
    path: &Path,
    from: usize,
    prefix: &str,
) -> io::Result<Vec<Event>> {
    let entry = current(path)?;
    let mut matched: Vec<usize> = {
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        index
            .positions
            .iter()
            .filter(|(id, pos)| **pos >= from && id.starts_with(prefix))
            .map(|(_, &pos)| pos)
            .collect()
    };
    if matched.is_empty() {
        return Ok(Vec::new());
    }
    matched.sort_unstable();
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
    inspect: impl FnOnce(
        &StatusProjection,
        &HashMap<String, usize>,
        &HashMap<String, usize>,
    ) -> T,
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
    inspect: impl FnOnce(&HashMap<String, usize>, &HashMap<String, usize>) -> T,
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
    Ok(index.status.retired_receipts.contains(source_event_id))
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
