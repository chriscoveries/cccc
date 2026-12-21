use cccc_contracts::Event;
use std::collections::HashMap;
use std::io;
use std::path::Path;

use super::{current, lookup};

pub(crate) fn inspect<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(&index.events, &index.positions))
}

pub(crate) fn inspect_status<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &HashMap<String, usize>, &HashMap<String, usize>) -> T,
) -> io::Result<T> {
    let entry = current(path)?;
    let index = entry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok(inspect(
        &index.events,
        &index.positions,
        &index.actor_generations,
    ))
}

pub(crate) fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    lookup::find_event(path, event_id)
}

pub(crate) fn find_idempotent(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    lookup::find_idempotent(path, kind, by, client_id)
}

pub(crate) fn find_relay(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    lookup::find_relay(path, source_event_id)
}

pub(crate) fn event_positions(
    path: &Path,
    event_ids: &[&str],
) -> io::Result<HashMap<String, usize>> {
    lookup::event_positions(path, event_ids)
}
