use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::path::Path;

use crate::ledger::revisions;

use super::{LedgerIndex, cache, current};

fn resolve_indexed_events(
    path: &Path,
    cache_misses: bool,
    mut select: impl FnMut(&LedgerIndex) -> Vec<usize>,
) -> io::Result<Vec<Event>> {
    for attempt in 0..3 {
        let entry = current(path)?;
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let positions = select(&index);
        if positions.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(events) = index.get_cached_positions(&positions, cache_misses) {
            return Ok(events);
        }
        let source_lock = crate::ledger::acquire_reader_lock(path)?;
        if revisions(path)? == index.revisions {
            let events = index.load_positions_locked(&positions, cache_misses)?;
            drop(source_lock);
            return Ok(events);
        }
        drop(source_lock);
        drop(index);
        if attempt == 2 {
            let mut index = entry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let source_lock = crate::ledger::acquire_reader_lock(path)?;
            let next_revisions = revisions(path)?;
            if index.revisions != next_revisions {
                *index = LedgerIndex::rebuild(path, next_revisions)?;
                cache::note_rebuild();
            }
            let positions = select(&index);
            let events = if positions.is_empty() {
                Vec::new()
            } else {
                index.load_positions_locked(&positions, cache_misses)?
            };
            let weight = index.cache_weight();
            drop(source_lock);
            drop(index);
            cache::update_weight(path, weight, &entry);
            return Ok(events);
        }
    }
    unreachable!("loop returns on final attempt")
}

fn with_all_events<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &LedgerIndex) -> T,
) -> io::Result<T> {
    let mut inspect = Some(inspect);
    for attempt in 0..3 {
        let observed = {
            let _source_lock = crate::ledger::acquire_reader_lock(path)?;
            revisions(path)?
        };
        let weight = observed.iter().map(|revision| revision.len).sum();
        let entry = cache::entry(path, weight);
        let needs_rebuild = {
            let index = entry
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if index.revisions == observed {
                let source_lock = crate::ledger::acquire_reader_lock(path)?;
                if revisions(path)? == index.revisions {
                    let events = index.load_all_events_locked()?;
                    drop(source_lock);
                    let inspect = inspect.take().expect("inspect callback");
                    return Ok(inspect(&events, &index));
                }
                drop(source_lock);
                false
            } else {
                true
            }
        };
        if attempt == 2 || needs_rebuild {
            let mut index = entry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let source_lock = crate::ledger::acquire_reader_lock(path)?;
            let next_revisions = revisions(path)?;
            if index.revisions != next_revisions {
                let (rebuilt, all_events) =
                    LedgerIndex::rebuild_returning_events(path, next_revisions)?;
                *index = rebuilt;
                cache::note_rebuild();
                let weight = index.cache_weight();
                drop(source_lock);
                let inspect = inspect.take().expect("inspect callback");
                let output = inspect(&all_events, &index);
                drop(all_events);
                drop(index);
                cache::update_weight(path, weight, &entry);
                return Ok(output);
            }
            let events = index.load_all_events_locked()?;
            let weight = index.cache_weight();
            drop(source_lock);
            let inspect = inspect.take().expect("inspect callback");
            let output = inspect(&events, &index);
            drop(events);
            drop(index);
            cache::update_weight(path, weight, &entry);
            return Ok(output);
        }
    }
    unreachable!("loop returns on final attempt")
}

fn with_streamed_events<T>(
    path: &Path,
    mut visit: impl FnMut(usize, &Event, &LedgerIndex) -> ControlFlow<T>,
) -> io::Result<Option<T>> {
    for attempt in 0..3 {
        let entry = current(path)?;
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let source_lock = crate::ledger::acquire_reader_lock(path)?;
        if revisions(path)? == index.revisions {
            let outcome = index.visit_events_locked(|pos, event| visit(pos, event, &index))?;
            drop(source_lock);
            return Ok(outcome);
        }
        drop(source_lock);
        drop(index);
        if attempt == 2 {
            let mut index = entry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let source_lock = crate::ledger::acquire_reader_lock(path)?;
            let next_revisions = revisions(path)?;
            if index.revisions != next_revisions {
                *index = LedgerIndex::rebuild(path, next_revisions)?;
                cache::note_rebuild();
            }
            let outcome = index.visit_events_locked(|pos, event| visit(pos, event, &index))?;
            let weight = index.cache_weight();
            drop(source_lock);
            drop(index);
            cache::update_weight(path, weight, &entry);
            return Ok(outcome);
        }
    }
    unreachable!("loop returns on final attempt")
}

pub(crate) fn read_all(path: &Path) -> io::Result<Vec<Event>> {
    for attempt in 0..3 {
        let observed = {
            let _source_lock = crate::ledger::acquire_reader_lock(path)?;
            revisions(path)?
        };
        let weight = observed.iter().map(|revision| revision.len).sum();
        let entry = cache::entry(path, weight);
        let needs_rebuild = {
            let index = entry
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if index.revisions == observed {
                let source_lock = crate::ledger::acquire_reader_lock(path)?;
                if revisions(path)? == index.revisions {
                    let events = index.load_all_events_locked()?;
                    drop(source_lock);
                    return Ok(events);
                }
                drop(source_lock);
                false
            } else {
                true
            }
        };
        if attempt == 2 || needs_rebuild {
            let mut index = entry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let source_lock = crate::ledger::acquire_reader_lock(path)?;
            let next_revisions = revisions(path)?;
            if index.revisions != next_revisions {
                let (rebuilt, all_events) =
                    LedgerIndex::rebuild_returning_events(path, next_revisions)?;
                *index = rebuilt;
                cache::note_rebuild();
                let weight = index.cache_weight();
                drop(source_lock);
                drop(index);
                cache::update_weight(path, weight, &entry);
                return Ok(all_events);
            }
            let events = index.load_all_events_locked()?;
            let weight = index.cache_weight();
            drop(source_lock);
            drop(index);
            cache::update_weight(path, weight, &entry);
            return Ok(events);
        }
    }
    unreachable!("loop returns on final attempt")
}

pub(crate) fn events_after(path: &Path, event_id: &str, limit: usize) -> io::Result<Vec<Event>> {
    resolve_indexed_events(path, true, |index| {
        let Some(start) = index.positions.get(event_id).copied() else {
            return Vec::new();
        };
        let from = start.saturating_add(1);
        let to = from.saturating_add(limit).min(index.len());
        (from..to).collect()
    })
}

pub(crate) fn inspect_positions<T>(
    path: &Path,
    inspect: impl FnOnce(&HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&index.positions))
}

pub(crate) fn inspect_status_metadata<T>(
    path: &Path,
    inspect: impl FnOnce(&HashMap<String, usize>, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&index.positions, &index.actor_generations))
}

pub(crate) fn inspect_event_status<T>(
    path: &Path,
    event_id: &str,
    inspect: impl FnOnce(Option<&Event>, &HashMap<String, usize>, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let mut inspect = Some(inspect);
    for attempt in 0..3 {
        let entry = current(path)?;
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(position) = index.positions.get(event_id).copied() else {
            let inspect = inspect.take().expect("inspect callback");
            return Ok(inspect(None, &index.positions, &index.actor_generations));
        };
        if let Some(events) = index.get_cached_positions(&[position], true) {
            let inspect = inspect.take().expect("inspect callback");
            return Ok(inspect(
                events.first(),
                &index.positions,
                &index.actor_generations,
            ));
        }
        let source_lock = crate::ledger::acquire_reader_lock(path)?;
        if revisions(path)? == index.revisions {
            let events = index.load_positions_locked(&[position], true)?;
            drop(source_lock);
            let inspect = inspect.take().expect("inspect callback");
            return Ok(inspect(
                events.first(),
                &index.positions,
                &index.actor_generations,
            ));
        }
        drop(source_lock);
        drop(index);
        if attempt == 2 {
            let mut index = entry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let source_lock = crate::ledger::acquire_reader_lock(path)?;
            let next_revisions = revisions(path)?;
            if index.revisions != next_revisions {
                *index = LedgerIndex::rebuild(path, next_revisions)?;
                cache::note_rebuild();
            }
            let event = match index.positions.get(event_id).copied() {
                Some(position) => index
                    .load_positions_locked(&[position], true)?
                    .into_iter()
                    .next(),
                None => None,
            };
            let weight = index.cache_weight();
            drop(source_lock);
            let inspect = inspect.take().expect("inspect callback");
            let output = inspect(event.as_ref(), &index.positions, &index.actor_generations);
            drop(index);
            cache::update_weight(path, weight, &entry);
            return Ok(output);
        }
    }
    unreachable!("loop returns on final attempt")
}

pub(crate) fn visit_events<T>(
    path: &Path,
    mut visit: impl FnMut(usize, &Event, &HashMap<String, usize>) -> ControlFlow<T>,
) -> io::Result<Option<T>> {
    with_streamed_events(path, |pos, event, index| {
        visit(pos, event, &index.positions)
    })
}

pub(crate) fn visit_status<T>(
    path: &Path,
    mut visit: impl FnMut(
        usize,
        &Event,
        &HashMap<String, usize>,
        &HashMap<String, usize>,
    ) -> ControlFlow<T>,
) -> io::Result<Option<T>> {
    with_streamed_events(path, |pos, event, index| {
        visit(pos, event, &index.positions, &index.actor_generations)
    })
}

pub(crate) fn fold_status<T>(
    path: &Path,
    mut visit: impl FnMut(usize, &Event, &HashMap<String, usize>, &HashMap<String, usize>),
    finish: impl FnOnce(&HashMap<String, usize>, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let mut finish = Some(finish);
    for attempt in 0..3 {
        let entry = current(path)?;
        let index = entry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let source_lock = crate::ledger::acquire_reader_lock(path)?;
        if revisions(path)? == index.revisions {
            index.visit_events_locked(|pos, event| {
                visit(pos, event, &index.positions, &index.actor_generations);
                ControlFlow::<()>::Continue(())
            })?;
            drop(source_lock);
            let finish = finish.take().expect("finish callback");
            return Ok(finish(&index.positions, &index.actor_generations));
        }
        drop(source_lock);
        drop(index);
        if attempt == 2 {
            let mut index = entry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let source_lock = crate::ledger::acquire_reader_lock(path)?;
            let next_revisions = revisions(path)?;
            if index.revisions != next_revisions {
                *index = LedgerIndex::rebuild(path, next_revisions)?;
                cache::note_rebuild();
            }
            index.visit_events_locked(|pos, event| {
                visit(pos, event, &index.positions, &index.actor_generations);
                ControlFlow::<()>::Continue(())
            })?;
            let weight = index.cache_weight();
            drop(source_lock);
            let finish = finish.take().expect("finish callback");
            let output = finish(&index.positions, &index.actor_generations);
            drop(index);
            cache::update_weight(path, weight, &entry);
            return Ok(output);
        }
    }
    unreachable!("loop returns on final attempt")
}

pub(crate) fn inspect<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    with_all_events(path, |events, index| inspect(events, &index.positions))
}

pub(crate) fn inspect_status<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    with_all_events(path, |events, index| {
        inspect(events, &index.positions, &index.actor_generations)
    })
}

pub(crate) fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    Ok(resolve_indexed_events(path, true, |index| {
        index.positions.get(event_id).copied().into_iter().collect()
    })?
    .into_iter()
    .next())
}

pub(crate) fn find_idempotent(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    let key = (
        kind.to_owned().into_boxed_str(),
        by.to_owned().into_boxed_str(),
        client_id.to_owned().into_boxed_str(),
    );
    Ok(resolve_indexed_events(path, true, |index| {
        index
            .client_ids
            .get(&key)
            .map(|&position| position as usize)
            .into_iter()
            .collect()
    })?
    .into_iter()
    .next())
}

pub(crate) fn find_relay(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    Ok(resolve_indexed_events(path, true, |index| {
        index
            .relays
            .get(source_event_id)
            .map(|&(position, _)| position as usize)
            .into_iter()
            .collect()
    })?
    .into_iter()
    .next())
}
