use cccc_contracts::Event;
use flate2::read::GzDecoder;
use fs2::FileExt;
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

mod browser_delivery;
mod reverse;
pub(crate) mod snapshot;
pub use browser_delivery::{
    BROWSER_DELIVERY_DETAILS_RESTRICTED, BROWSER_DELIVERY_TRANSPORT,
    RESTRICT_BROWSER_DELIVERY_DETAILS, has_browser_delivery_diagnostics,
    restrict_browser_delivery_data, restrict_browser_delivery_event,
    restrict_browser_delivery_status,
};
pub use reverse::visit_newest_first;

/// Visit a committed oldest-first snapshot without retaining Event payloads.
/// Source identities and byte bounds are captured under the reader lock. Only
/// the rotating active file is pinned; sealed archives open on demand with
/// identity validation. Decoding and callbacks run after the lock is released.
pub fn visit_snapshot_oldest_first(
    path: &Path,
    mut visit: impl FnMut(Event) -> std::ops::ControlFlow<()>,
) -> io::Result<()> {
    snapshot::Snapshot::open(path)?.visit(&[], |event, _| visit(event))?;
    Ok(())
}

/// A complete snapshot fold either resumes from its committed offsets or starts
/// over when the ledger's identity or source sequence changed.
#[derive(Default)]
pub struct SnapshotCursor {
    path: Option<PathBuf>,
    sources: Vec<snapshot::Source>,
    offsets: Vec<u64>,
}

/// Applied in order to the caller's derived state while updating a cursor.
pub enum SnapshotUpdate {
    /// Discard the previous state before applying the following events.
    Reset,
    Event(Event),
}

impl SnapshotCursor {
    /// Visit newly committed events, or reset and visit the whole snapshot
    /// when the path or captured source identities change.
    ///
    /// The caller must not publish its derived state when this returns an
    /// error. The cursor is invalidated on error, so the next successful call
    /// begins with `Reset`, including after a partially visited snapshot.
    pub fn visit(&mut self, path: &Path, mut apply: impl FnMut(SnapshotUpdate)) -> io::Result<()> {
        let snapshot = match snapshot::Snapshot::open(path) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                *self = Self::default();
                return Err(error);
            }
        };
        let resumes = self.path.as_deref() == Some(path) && snapshot.extends(&self.sources);
        if !resumes {
            apply(SnapshotUpdate::Reset);
        }
        let offsets = if resumes {
            self.offsets.as_slice()
        } else {
            &[]
        };
        let next_offsets = match snapshot.visit(offsets, |event, _| {
            apply(SnapshotUpdate::Event(event));
            std::ops::ControlFlow::Continue(())
        }) {
            Ok(offsets) => offsets,
            Err(error) => {
                *self = Self::default();
                return Err(error);
            }
        };
        self.path = Some(path.to_path_buf());
        self.sources = snapshot.sources;
        self.offsets = next_offsets;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceRevision {
    pub(crate) path: PathBuf,
    pub(crate) len: u64,
    pub(crate) modified: Option<SystemTime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EventLocation {
    pub(crate) source: u32,
    /// Byte start in the decoded stream for gzip, physical bytes otherwise.
    pub(crate) offset: u64,
    /// Byte length of the stored line (including trailing newline if present).
    pub(crate) len: u32,
}

impl EventLocation {
    pub(crate) fn new(source: usize, offset: u64, end: u64) -> io::Result<Self> {
        let source = u32::try_from(source).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "ledger source count overflow")
        })?;
        let length = end
            .checked_sub(offset)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid ledger range"))?;
        let len = u32::try_from(length).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "ledger event exceeds 4 GiB")
        })?;
        Ok(Self {
            source,
            offset,
            len,
        })
    }

    pub(crate) fn end(self) -> u64 {
        self.offset.saturating_add(u64::from(self.len))
    }
}

impl Ord for EventLocation {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.source, self.offset, self.len).cmp(&(other.source, other.offset, other.len))
    }
}

impl PartialOrd for EventLocation {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

pub(crate) struct IndexedEventRef<'a> {
    pub(crate) id: &'a str,
    pub(crate) kind: &'a str,
    pub(crate) group_id: &'a str,
    pub(crate) by: &'a str,
    pub(crate) client_id: Option<&'a str>,
    pub(crate) src_group_id: Option<&'a str>,
    pub(crate) src_event_id: Option<&'a str>,
    pub(crate) actor_id: Option<&'a str>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIndexedEvent<'a> {
    #[serde(default)]
    #[allow(dead_code)]
    v: u8,
    #[serde(default, borrow)]
    id: std::borrow::Cow<'a, str>,
    #[serde(default, borrow)]
    #[allow(dead_code)]
    ts: std::borrow::Cow<'a, str>,
    #[serde(borrow)]
    kind: std::borrow::Cow<'a, str>,
    #[serde(borrow)]
    group_id: std::borrow::Cow<'a, str>,
    #[serde(default, borrow)]
    #[allow(dead_code)]
    scope_key: std::borrow::Cow<'a, str>,
    #[serde(default, borrow)]
    by: std::borrow::Cow<'a, str>,
    #[serde(default)]
    data: RawIndexedEventData,
}

#[derive(Default)]
struct RawIndexedEventData {
    client_id: Option<String>,
    src_group_id: Option<String>,
    src_event_id: Option<String>,
    actor_id: Option<String>,
}

impl<'de> serde::Deserialize<'de> for RawIndexedEventData {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RawIndexedEventData;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut data = RawIndexedEventData::default();
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    match key.as_ref() {
                        "client_id" => data.client_id = map.next_value::<OptionalJsonString>()?.0,
                        "src_group_id" => {
                            data.src_group_id = map.next_value::<OptionalJsonString>()?.0;
                        }
                        "src_event_id" => {
                            data.src_event_id = map.next_value::<OptionalJsonString>()?.0;
                        }
                        "actor" => data.actor_id = map.next_value::<OptionalActorId>()?.0,
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(data)
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

struct OptionalJsonString(Option<String>);

impl<'de> serde::Deserialize<'de> for OptionalJsonString {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = OptionalJsonString;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("any JSON value")
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(Some(value.to_owned())))
            }
            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(Some(value)))
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(None))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(None))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(None))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(None))
            }
            fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(None))
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(OptionalJsonString(None))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(OptionalJsonString(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                while map.next_key::<serde::de::IgnoredAny>()?.is_some() {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(OptionalJsonString(None))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

struct OptionalActorId(Option<String>);

impl<'de> serde::Deserialize<'de> for OptionalActorId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = OptionalActorId;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("any JSON value")
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(OptionalActorId(None))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(OptionalActorId(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut actor_id = None;
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    if key.as_ref() == "id" {
                        actor_id = map.next_value::<OptionalJsonString>()?.0;
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(OptionalActorId(actor_id))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Debug, Default)]
pub struct LedgerFollower {
    initialized: bool,
    sources: BTreeMap<PathBuf, SourceRevision>,
    last_event_id: Option<String>,
}

impl LedgerFollower {
    pub fn at_end(path: &Path) -> io::Result<(Self, Option<String>)> {
        // The active file is replaced during compaction. Lock the same stable
        // boundary as append/compact so offsets and cursor describe one state.
        let _lock = ledger_lock_file(path)?;
        FileExt::lock_shared(&_lock)?;
        let sources = revisions(path)?
            .into_iter()
            .map(|revision| (revision.path.clone(), revision))
            .collect();
        let cursor = tail(path, 1)?.last().map(|event| event.id.clone());
        Ok((
            Self {
                initialized: true,
                sources,
                last_event_id: cursor.clone(),
            },
            cursor,
        ))
    }

    pub fn poll(&mut self, path: &Path) -> io::Result<Vec<Event>> {
        let _lock = ledger_lock_file(path)?;
        if self.initialized {
            match FileExt::try_lock_shared(&_lock) {
                Ok(()) => {}
                Err(error)
                    if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() =>
                {
                    return Ok(Vec::new());
                }
                Err(error) => return Err(error),
            }
        } else {
            FileExt::lock_shared(&_lock)?;
        }

        let group_id = ledger_group_id(path);
        let revisions = revisions(path)?;
        let mut next_sources: BTreeMap<_, _> = revisions
            .iter()
            .cloned()
            .map(|revision| (revision.path.clone(), revision))
            .collect();
        if !self.initialized {
            let cursor = tail(path, 1)?.last().map(|event| event.id.clone());
            self.initialized = true;
            self.sources = next_sources;
            self.last_event_id = cursor;
            return Ok(Vec::new());
        }
        if self.sources == next_sources {
            return Ok(Vec::new());
        }

        let source_set_changed = self.sources.keys().ne(next_sources.keys());
        let appended = if source_set_changed {
            // Byte offsets belong to files, not the reused active pathname.
            // Search backward only as far as the last delivered ID; rotation
            // must not build an index of the entire historical prefix.
            read_after_cursor(path, self.last_event_id.as_deref(), &group_id)?
        } else {
            let mut appended = Vec::new();
            for revision in &revisions {
                let previous = self
                    .sources
                    .get(&revision.path)
                    .expect("unchanged source set");
                let offset = if revision.len >= previous.len {
                    previous.len
                } else {
                    0
                };
                if offset < revision.len {
                    let (events, consumed_end) =
                        read_source_from(&revision.path, offset, &group_id)?;
                    appended.extend(events);
                    next_sources
                        .get_mut(&revision.path)
                        .expect("current source")
                        .len = consumed_end;
                }
            }
            appended
        };
        if let Some(event) = appended.last() {
            self.last_event_id = Some(event.id.clone());
        } else if next_sources.get(path).is_none_or(|source| source.len == 0)
            && next_sources.len() <= 1
        {
            self.last_event_id = None;
        }
        self.sources = next_sources;
        Ok(appended)
    }
}

pub fn append(path: &Path, event: &Event) -> io::Result<()> {
    append_with(path, event, append_locked)
}

fn append_with(
    path: &Path,
    event: &Event,
    write: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let lock = acquire_writer_lock(path)?;

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)?;
    let original_len = file.metadata()?.len();
    let mut encoded = serde_json::to_vec(event).map_err(io::Error::other)?;
    encoded.push(b'\n');
    if original_len > 0 {
        file.seek(SeekFrom::End(-1))?;
        let mut last = [0_u8; 1];
        file.read_exact(&mut last)?;
        if last[0] != b'\n' {
            encoded.insert(0, b'\n');
        }
        file.seek(SeekFrom::End(0))?;
    }
    let result = write(&mut file, &encoded);
    if let Err(error) = result {
        if matches!(
            appended_bytes_match(&mut file, original_len, &encoded),
            Ok(true)
        ) {
            let source = snapshot::Source::from_file(path, &file).ok();
            let _ = FileExt::unlock(&lock);
            if let Some(source) = source {
                crate::inbox::projection::note_append(
                    path,
                    event,
                    source,
                    original_len,
                    original_len + encoded.len() as u64,
                );
            }
            crate::ledger_index::note_append(path, event, encoded.len());
            return Ok(());
        }
        file.set_len(original_len).map_err(|rollback| {
            io::Error::other(format!(
                "{error}; rollback_failed: could not truncate incomplete ledger append: {rollback}"
            ))
        })?;
        file.sync_data().map_err(|rollback| {
            io::Error::other(format!(
                "{error}; rollback_failed: could not sync ledger rollback: {rollback}"
            ))
        })?;
        let _ = FileExt::unlock(&lock);
        return Err(error);
    }
    let source = snapshot::Source::from_file(path, &file).ok();
    let _ = FileExt::unlock(&lock);
    if let Some(source) = source {
        crate::inbox::projection::note_append(
            path,
            event,
            source,
            original_len,
            original_len + encoded.len() as u64,
        );
    }
    crate::ledger_index::note_append(path, event, encoded.len());
    Ok(())
}

pub(crate) fn acquire_writer_lock(path: &Path) -> io::Result<File> {
    let lock = ledger_lock_file(path)?;
    lock.lock_exclusive()?;
    Ok(lock)
}

pub(crate) fn acquire_reader_lock(path: &Path) -> io::Result<File> {
    let lock = ledger_lock_file(path)?;
    FileExt::lock_shared(&lock)?;
    Ok(lock)
}

fn ledger_lock_file(path: &Path) -> io::Result<File> {
    let lock_path = ledger_lock_path(path);
    // The ledger's directory belongs to its Group, and deleting the Group
    // renames that directory away. Create only the levels below it, so a
    // reader or writer that outlives the Group fails with NotFound instead of
    // recreating an empty Group directory (which would also block a rollback).
    let mut dir = path.parent().unwrap_or_else(|| Path::new("")).to_path_buf();
    for name in ["state", "ledger"] {
        dir.push(name);
        match std::fs::create_dir(&dir) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
    }
    let mut lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)?;
    if lock.metadata()?.len() == 0 {
        lock.write_all(&[0])?;
        lock.flush()?;
    }
    lock.seek(SeekFrom::Start(0))?;
    Ok(lock)
}

fn ledger_lock_path(path: &Path) -> PathBuf {
    path.parent()
        .unwrap_or_else(|| Path::new(""))
        .join("state/ledger/ledger.lock")
}

fn appended_bytes_match(file: &mut File, original_len: u64, expected: &[u8]) -> io::Result<bool> {
    let expected_len = u64::try_from(expected.len()).map_err(io::Error::other)?;
    if file.metadata()?.len() != original_len.saturating_add(expected_len) {
        return Ok(false);
    }
    file.seek(SeekFrom::Start(original_len))?;
    let mut actual = vec![0; expected.len()];
    file.read_exact(&mut actual)?;
    Ok(actual == expected)
}

fn append_locked(file: &mut File, encoded: &[u8]) -> io::Result<()> {
    file.write_all(encoded)?;
    file.sync_data()
}

#[track_caller]
pub fn read_all(path: &Path) -> io::Result<Vec<Event>> {
    note_index_query("read_all");
    crate::ledger_index::read_all(path)
}

#[allow(dead_code)]
pub(crate) fn read_all_uncached(path: &Path) -> io::Result<Vec<Event>> {
    let group_id = ledger_group_id(path);
    let mut events = Vec::new();
    for source in source_paths(path)? {
        events.extend(read_source(&source, &group_id)?);
    }
    Ok(events)
}

const LEDGER_READ_BUF_BYTES: usize = 64 * 1024;

pub(crate) fn visit_sources_metadata(
    path: &Path,
    sources: &[SourceRevision],
    mut visit: impl FnMut(&IndexedEventRef<'_>, EventLocation),
) -> io::Result<()> {
    let group_id = ledger_group_id(path);
    for (source_index, revision) in sources.iter().enumerate() {
        visit_source_metadata(&revision.path, source_index, &group_id, &mut visit)?;
    }
    Ok(())
}

pub(crate) fn visit_sources_with_locations(
    path: &Path,
    sources: &[SourceRevision],
    mut visit: impl FnMut(Event, EventLocation),
) -> io::Result<()> {
    let group_id = ledger_group_id(path);
    for (source_index, revision) in sources.iter().enumerate() {
        visit_source_with_locations(&revision.path, source_index, &group_id, &mut visit)?;
    }
    Ok(())
}

pub(crate) fn read_events_at_locations(
    sources: &[SourceRevision],
    locations: &[EventLocation],
) -> io::Result<Vec<Event>> {
    if locations.is_empty() {
        return Ok(Vec::new());
    }
    let mut ordered: Vec<(usize, EventLocation)> = locations.iter().copied().enumerate().collect();
    ordered.sort_unstable_by_key(|(_, location)| *location);
    let mut result: Vec<Option<Event>> = vec![None; locations.len()];
    let mut start = 0;
    while start < ordered.len() {
        let source = ordered[start].1.source;
        let mut end = start + 1;
        while end < ordered.len() && ordered[end].1.source == source {
            end += 1;
        }
        let source_path = &sources
            .get(source as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing ledger source"))?
            .path;
        read_source_locations(source_path, &ordered[start..end], &mut result)?;
        start = end;
    }
    result
        .into_iter()
        .map(|event| {
            event.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing ledger event"))
        })
        .collect()
}

pub(crate) fn stream_source_locations<T>(
    path: &Path,
    base_position: usize,
    locations: &[EventLocation],
    mut on_event: impl FnMut(usize, Event) -> ControlFlow<T>,
) -> io::Result<Option<T>> {
    if locations.is_empty() {
        return Ok(None);
    }
    if is_gzip(path) {
        let mut decoder = GzDecoder::new(File::open(path)?);
        let mut cursor = 0_u64;
        let mut buf = Vec::new();
        for (offset_index, &location) in locations.iter().enumerate() {
            let skip = location.offset.checked_sub(cursor).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "overlapping ledger locations")
            })?;
            if skip > 0
                && io::copy(&mut Read::by_ref(&mut decoder).take(skip), &mut io::sink())? != skip
            {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let event = read_event_slice(&mut decoder, location, &mut buf)?;
            cursor = location.end();
            if let ControlFlow::Break(done) = on_event(base_position + offset_index, event) {
                return Ok(Some(done));
            }
        }
        return Ok(None);
    }
    let file = File::open(path)?;
    FileExt::lock_shared(&file)?;
    let mut outcome = None;
    let read_result = (|| -> io::Result<()> {
        let mut reader = BufReader::with_capacity(LEDGER_READ_BUF_BYTES, &file);
        let mut cursor = 0_u64;
        let mut buf = Vec::new();
        for (offset_index, &location) in locations.iter().enumerate() {
            if location.offset != cursor {
                reader.seek(SeekFrom::Start(location.offset))?;
            }
            let event = read_event_slice(&mut reader, location, &mut buf)?;
            cursor = location.end();
            if let ControlFlow::Break(done) = on_event(base_position + offset_index, event) {
                outcome = Some(done);
                break;
            }
        }
        Ok(())
    })();
    let unlock = FileExt::unlock(&file);
    read_result.and(unlock)?;
    Ok(outcome)
}

fn visit_source_metadata(
    path: &Path,
    source_index: usize,
    group_id: &str,
    visit: &mut impl FnMut(&IndexedEventRef<'_>, EventLocation),
) -> io::Result<()> {
    if is_gzip(path) {
        let mut reader =
            BufReader::with_capacity(LEDGER_READ_BUF_BYTES, GzDecoder::new(File::open(path)?));
        let mut line = Vec::new();
        let mut offset = 0_u64;
        let mut line_no = 0_usize;
        while reader.read_until(b'\n', &mut line)? != 0 {
            line_no += 1;
            let end = offset + line.len() as u64;
            let raw = trim_ascii(&line);
            if !raw.is_empty()
                && let Some(event) = decode_indexed_event_line(raw, path, line_no, group_id)
            {
                let location = EventLocation::new(source_index, offset, end)?;
                let meta = IndexedEventRef {
                    id: event.id.as_ref(),
                    kind: event.kind.as_ref(),
                    group_id: event.group_id.as_ref(),
                    by: event.by.as_ref(),
                    client_id: event.data.client_id.as_deref(),
                    src_group_id: event.data.src_group_id.as_deref(),
                    src_event_id: event.data.src_event_id.as_deref(),
                    actor_id: event.data.actor_id.as_deref(),
                };
                visit(&meta, location);
            }
            offset = end;
            line.clear();
        }
        return Ok(());
    }
    let mut file = File::open(path)?;
    FileExt::lock_shared(&file)?;
    file.seek(SeekFrom::Start(0))?;
    let result = (|| -> io::Result<()> {
        let mut reader = BufReader::with_capacity(LEDGER_READ_BUF_BYTES, &file);
        let mut line = Vec::new();
        let mut offset = 0_u64;
        let mut line_no = 0_usize;
        loop {
            let read = reader.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            line_no += 1;
            let terminated = line.last() == Some(&b'\n');
            let raw = trim_ascii(&line);
            if !terminated && !raw.is_empty() && serde_json::from_slice::<Value>(raw).is_err() {
                break;
            }
            let end = offset + read as u64;
            if !raw.is_empty()
                && let Some(event) = decode_indexed_event_line(raw, path, line_no, group_id)
            {
                let location = EventLocation::new(source_index, offset, end)?;
                let meta = IndexedEventRef {
                    id: event.id.as_ref(),
                    kind: event.kind.as_ref(),
                    group_id: event.group_id.as_ref(),
                    by: event.by.as_ref(),
                    client_id: event.data.client_id.as_deref(),
                    src_group_id: event.data.src_group_id.as_deref(),
                    src_event_id: event.data.src_event_id.as_deref(),
                    actor_id: event.data.actor_id.as_deref(),
                };
                visit(&meta, location);
            }
            offset = end;
            line.clear();
        }
        Ok(())
    })();
    let unlock = FileExt::unlock(&file);
    result.and(unlock)
}

fn visit_source_with_locations(
    path: &Path,
    source_index: usize,
    group_id: &str,
    visit: &mut impl FnMut(Event, EventLocation),
) -> io::Result<()> {
    if is_gzip(path) {
        let mut reader =
            BufReader::with_capacity(LEDGER_READ_BUF_BYTES, GzDecoder::new(File::open(path)?));
        let mut line = Vec::new();
        let mut offset = 0_u64;
        let mut line_no = 0_usize;
        while reader.read_until(b'\n', &mut line)? != 0 {
            line_no += 1;
            let end = offset + line.len() as u64;
            let raw = trim_ascii(&line);
            if !raw.is_empty()
                && let Some(event) = decode_event_line(raw, path, line_no, group_id)
            {
                visit(event, EventLocation::new(source_index, offset, end)?);
            }
            offset = end;
            line.clear();
        }
        return Ok(());
    }
    let mut file = File::open(path)?;
    FileExt::lock_shared(&file)?;
    file.seek(SeekFrom::Start(0))?;
    let result = (|| -> io::Result<()> {
        let mut reader = BufReader::with_capacity(LEDGER_READ_BUF_BYTES, &file);
        let mut line = Vec::new();
        let mut offset = 0_u64;
        let mut line_no = 0_usize;
        loop {
            let read = reader.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            line_no += 1;
            let terminated = line.last() == Some(&b'\n');
            let raw = trim_ascii(&line);
            if !terminated && !raw.is_empty() && serde_json::from_slice::<Value>(raw).is_err() {
                break;
            }
            let end = offset + read as u64;
            if !raw.is_empty()
                && let Some(event) = decode_event_line(raw, path, line_no, group_id)
            {
                visit(event, EventLocation::new(source_index, offset, end)?);
            }
            offset = end;
            line.clear();
        }
        Ok(())
    })();
    let unlock = FileExt::unlock(&file);
    result.and(unlock)
}

fn decode_indexed_event_line<'a>(
    raw: &'a [u8],
    source: &Path,
    line_no: usize,
    group_id: &str,
) -> Option<RawIndexedEvent<'a>> {
    match serde_json::from_slice(raw) {
        Ok(event) => Some(event),
        Err(error) => {
            tracing::warn!(
                group_id,
                diagnostic_code = "invalid_data",
                diagnostic_action = "ledger_decode",
                source = %source.display(),
                line = line_no,
                %error,
                "skipping invalid ledger event"
            );
            None
        }
    }
}

fn read_source_locations(
    path: &Path,
    ordered: &[(usize, EventLocation)],
    result: &mut [Option<Event>],
) -> io::Result<()> {
    if is_gzip(path) {
        let mut decoder = GzDecoder::new(File::open(path)?);
        let mut cursor = 0_u64;
        let mut buf = Vec::new();
        let mut previous: Option<(EventLocation, usize)> = None;
        for &(slot, location) in ordered {
            if let Some((last, prev_slot)) = previous
                && last == location
            {
                result[slot] = result[prev_slot].clone();
                continue;
            }
            let skip = location.offset.checked_sub(cursor).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "overlapping ledger locations")
            })?;
            if skip > 0
                && io::copy(&mut Read::by_ref(&mut decoder).take(skip), &mut io::sink())? != skip
            {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let event = read_event_slice(&mut decoder, location, &mut buf)?;
            cursor = location.end();
            result[slot] = Some(event);
            previous = Some((location, slot));
        }
        return Ok(());
    }
    let mut file = File::open(path)?;
    FileExt::lock_shared(&file)?;
    let read_result = (|| -> io::Result<()> {
        let mut buf = Vec::new();
        let mut previous: Option<(EventLocation, usize)> = None;
        if ordered.len() <= 2 {
            for &(slot, location) in ordered {
                if let Some((last, prev_slot)) = previous
                    && last == location
                {
                    result[slot] = result[prev_slot].clone();
                    continue;
                }
                file.seek(SeekFrom::Start(location.offset))?;
                let event = read_event_slice(&mut file, location, &mut buf)?;
                result[slot] = Some(event);
                previous = Some((location, slot));
            }
        } else {
            let mut reader = BufReader::with_capacity(LEDGER_READ_BUF_BYTES, &file);
            let mut cursor = 0_u64;
            for &(slot, location) in ordered {
                if let Some((last, prev_slot)) = previous
                    && last == location
                {
                    result[slot] = result[prev_slot].clone();
                    continue;
                }
                if location.offset != cursor {
                    reader.seek(SeekFrom::Start(location.offset))?;
                }
                let event = read_event_slice(&mut reader, location, &mut buf)?;
                cursor = location.end();
                result[slot] = Some(event);
                previous = Some((location, slot));
            }
        }
        Ok(())
    })();
    let unlock = FileExt::unlock(&file);
    read_result.and(unlock)
}

fn read_event_slice(
    reader: &mut impl Read,
    location: EventLocation,
    buf: &mut Vec<u8>,
) -> io::Result<Event> {
    let length = usize::try_from(location.len).map_err(io::Error::other)?;
    buf.resize(length, 0);
    reader.read_exact(buf)?;
    serde_json::from_slice(trim_ascii(buf)).map_err(io::Error::other)
}

/// Visit canonical records for maintenance without retaining a query index.
/// The caller holds the stable writer lock for the entire visit.
pub(crate) fn visit_validated(
    path: &Path,
    mut visit: impl FnMut(Event) -> io::Result<()>,
) -> io::Result<()> {
    for source in source_paths(path)? {
        if is_gzip(&source) {
            visit_validated_source(
                BufReader::new(GzDecoder::new(File::open(&source)?)),
                &source,
                &mut visit,
            )?;
        } else {
            visit_validated_source(BufReader::new(File::open(&source)?), &source, &mut visit)?;
        }
    }
    Ok(())
}

fn visit_validated_source(
    mut reader: impl BufRead,
    source: &Path,
    visit: &mut impl FnMut(Event) -> io::Result<()>,
) -> io::Result<()> {
    let mut line = Vec::new();
    let mut line_no = 0_usize;
    while reader.read_until(b'\n', &mut line)? != 0 {
        line_no += 1;
        let raw = trim_ascii(&line);
        if !raw.is_empty() {
            visit(decode_validated(raw, source, line_no).map_err(io::Error::other)?)?;
        }
        line.clear();
    }
    Ok(())
}

/// Decode stored bytes as one complete event, or explain why they are not.
fn decode_validated(raw: &[u8], source: &Path, line_no: usize) -> Result<Event, String> {
    // Event's construction defaults generate an ID and timestamp. Those are
    // useful for new events, but cannot certify missing fields in stored bytes.
    #[derive(serde::Deserialize)]
    struct StoredIdentity<'a> {
        #[serde(borrow)]
        id: std::borrow::Cow<'a, str>,
        #[serde(borrow)]
        ts: std::borrow::Cow<'a, str>,
    }
    let invalid = |error: &dyn std::fmt::Display| {
        format!(
            "malformed ledger JSON at {}:{line_no}: {error}",
            source.display()
        )
    };
    if raw.first() != Some(&b'{') {
        return Err(invalid(&"event must be an object"));
    }
    let identity: StoredIdentity<'_> =
        serde_json::from_slice(raw).map_err(|error| invalid(&error))?;
    if identity.id.is_empty() || identity.ts.is_empty() {
        return Err(invalid(&"stored id and ts must be nonempty"));
    }
    serde_json::from_slice(raw).map_err(|error| invalid(&error))
}

fn source_paths(path: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let segments = path
        .parent()
        .map(|group| group.join("state/ledger/segments"));
    if let Some(segments) = segments.filter(|dir| dir.is_dir()) {
        let mut selected = BTreeMap::<PathBuf, PathBuf>::new();
        for candidate in std::fs::read_dir(segments)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|candidate| is_ledger_segment(candidate))
        {
            let logical = logical_segment_path(&candidate);
            let replace = !selected.contains_key(&logical) || is_gzip(&candidate);
            if replace {
                selected.insert(logical, candidate);
            }
        }
        // Rotation timestamps can go backwards. Canonical segments follow their
        // sequence; unsequenced names stay in lexical order before them. Keep
        // distinct logical sources even when they claim the same sequence.
        let mut ordered = selected
            .into_iter()
            .map(|(logical, physical)| {
                let sequence = logical
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(crate::ledger_archive::parse_segment_name)
                    .map_or(0, |(_, sequence, _, _)| sequence);
                ((sequence, logical), physical)
            })
            .collect::<Vec<_>>();
        ordered.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        paths.extend(ordered.into_iter().map(|(_, physical)| physical));
    }
    if path.exists() {
        paths.push(path.to_path_buf());
    }
    Ok(paths)
}

pub(crate) fn revisions(path: &Path) -> io::Result<Vec<SourceRevision>> {
    source_paths(path)?
        .into_iter()
        .map(|source| {
            let metadata = source.metadata()?;
            Ok(SourceRevision {
                path: source,
                len: metadata.len(),
                modified: metadata.modified().ok(),
            })
        })
        .collect()
}

fn read_source(path: &Path, group_id: &str) -> io::Result<Vec<Event>> {
    if is_gzip(path) {
        return read_events(
            BufReader::new(GzDecoder::new(File::open(path)?)),
            path,
            group_id,
        );
    }
    read_source_from(path, 0, group_id).map(|(events, _)| events)
}

fn read_source_from(path: &Path, offset: u64, group_id: &str) -> io::Result<(Vec<Event>, u64)> {
    if is_gzip(path) {
        return if offset == 0 {
            read_source(path, group_id)
                .and_then(|events| std::fs::metadata(path).map(|metadata| (events, metadata.len())))
        } else {
            Ok((Vec::new(), std::fs::metadata(path)?.len()))
        };
    }
    let mut file = File::open(path)?;
    FileExt::lock_shared(&file)?;
    file.seek(io::SeekFrom::Start(offset))?;
    let result = read_events_from(BufReader::new(&file), path, group_id, offset);
    let unlock = FileExt::unlock(&file);
    result.and_then(|events| unlock.map(|()| events))
}

fn read_events_from(
    mut reader: impl BufRead,
    source: &Path,
    group_id: &str,
    offset: u64,
) -> io::Result<(Vec<Event>, u64)> {
    let mut events = Vec::new();
    let mut line = Vec::new();
    let mut consumed = 0_u64;
    let mut line_no = 0;
    loop {
        let read = reader.read_until(b'\n', &mut line)?;
        if read == 0 {
            break;
        }
        line_no += 1;
        let terminated = line.last() == Some(&b'\n');
        let raw = trim_ascii(&line);
        if !terminated && !raw.is_empty() && serde_json::from_slice::<Value>(raw).is_err() {
            break;
        }
        if !raw.is_empty()
            && let Some(event) = decode_event_line(raw, source, line_no, group_id)
        {
            events.push(event);
        }
        consumed += read as u64;
        line.clear();
    }
    Ok((events, offset + consumed))
}

fn read_events(mut reader: impl BufRead, source: &Path, group_id: &str) -> io::Result<Vec<Event>> {
    let mut events = Vec::new();
    let mut line = Vec::new();
    let mut line_no = 0;
    while reader.read_until(b'\n', &mut line)? != 0 {
        line_no += 1;
        let raw = trim_ascii(&line);
        if raw.is_empty() {
            line.clear();
            continue;
        }
        if let Some(event) = decode_event_line(raw, source, line_no, group_id) {
            events.push(event);
        }
        line.clear();
    }
    Ok(events)
}

fn decode_event_line(raw: &[u8], source: &Path, line_no: usize, group_id: &str) -> Option<Event> {
    match serde_json::from_slice(raw) {
        Ok(event) => Some(event),
        Err(error) => {
            tracing::warn!(
                group_id,
                diagnostic_code = "invalid_data",
                diagnostic_action = "ledger_decode",
                source = %source.display(),
                line = line_no,
                %error,
                "skipping invalid ledger event"
            );
            None
        }
    }
}

fn ledger_group_id(path: &Path) -> String {
    path.parent()
        .and_then(Path::file_name)
        .and_then(|value| value.to_str())
        .unwrap_or_default()
        .to_owned()
}

fn is_ledger_segment(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("");
    name.ends_with(".jsonl") || name.ends_with(".jsonl.gz")
}

fn is_gzip(path: &Path) -> bool {
    path.extension().is_some_and(|extension| extension == "gz")
}

fn logical_segment_path(path: &Path) -> PathBuf {
    if !is_gzip(path) {
        return path.to_path_buf();
    }
    path.with_extension("")
}

pub fn tail(path: &Path, limit: usize) -> io::Result<Vec<Event>> {
    tail_filtered(path, limit, None).map(|(events, _)| events)
}

pub fn tail_filtered(
    path: &Path,
    limit: usize,
    kind: Option<&str>,
) -> io::Result<(Vec<Event>, bool)> {
    if limit == 0 {
        return Ok((Vec::new(), false));
    }

    // Compaction replaces the active file and adds segments; read one stable
    // set of sources rather than racing a rename between listing and open.
    let _lock = acquire_reader_lock(path)?;
    let target = limit.saturating_add(1);
    let mut newest_first = Vec::with_capacity(target);
    let group_id = ledger_group_id(path);
    for source in source_paths(path)?.iter().rev() {
        let remaining = target.saturating_sub(newest_first.len());
        if remaining == 0 {
            break;
        }
        newest_first.extend(read_source_reverse(
            source, remaining, kind, &group_id, None,
        )?);
    }

    let has_more = newest_first.len() > limit;
    newest_first.truncate(limit);
    newest_first.reverse();
    Ok((newest_first, has_more))
}

#[track_caller]
pub fn events_after(path: &Path, event_id: &str, limit: usize) -> io::Result<Vec<Event>> {
    if event_id.trim().is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    note_index_query("events_after");
    crate::ledger_index::events_after(path, event_id, limit)
}

/// Compute a projection without cloning the full history. The callback holds
/// the index read lock: return owned results before appending or calling other
/// ledger operations for the same path.
#[track_caller]
pub fn inspect<T>(
    path: &Path,
    inspect: impl FnOnce(&[Event], &std::collections::HashMap<String, usize>) -> T,
) -> io::Result<T> {
    note_index_query("inspect");
    crate::ledger_index::inspect(path, inspect)
}

#[track_caller]
pub fn inspect_status<T>(
    path: &Path,
    inspect: impl FnOnce(
        &[Event],
        &std::collections::HashMap<String, usize>,
        &std::collections::HashMap<String, usize>,
    ) -> T,
) -> io::Result<T> {
    note_index_query("inspect_status");
    crate::ledger_index::inspect_status(path, inspect)
}

#[track_caller]
pub fn inspect_positions<T>(
    path: &Path,
    inspect: impl FnOnce(&std::collections::HashMap<String, usize>) -> T,
) -> io::Result<T> {
    note_index_query("inspect_positions");
    crate::ledger_index::inspect_positions(path, inspect)
}

#[track_caller]
pub fn inspect_status_metadata<T>(
    path: &Path,
    inspect: impl FnOnce(
        &std::collections::HashMap<String, usize>,
        &std::collections::HashMap<String, usize>,
    ) -> T,
) -> io::Result<T> {
    note_index_query("inspect_status_metadata");
    crate::ledger_index::inspect_status_metadata(path, inspect)
}

#[track_caller]
pub fn inspect_event_status<T>(
    path: &Path,
    event_id: &str,
    inspect: impl FnOnce(
        Option<&Event>,
        &std::collections::HashMap<String, usize>,
        &std::collections::HashMap<String, usize>,
    ) -> T,
) -> io::Result<T> {
    note_index_query("inspect_event_status");
    crate::ledger_index::inspect_event_status(path, event_id, inspect)
}

#[track_caller]
pub fn visit_events<T>(
    path: &Path,
    visit: impl FnMut(usize, &Event, &std::collections::HashMap<String, usize>) -> ControlFlow<T>,
) -> io::Result<Option<T>> {
    note_index_query("visit_events");
    crate::ledger_index::visit_events(path, visit)
}

#[track_caller]
pub fn visit_status<T>(
    path: &Path,
    visit: impl FnMut(
        usize,
        &Event,
        &std::collections::HashMap<String, usize>,
        &std::collections::HashMap<String, usize>,
    ) -> ControlFlow<T>,
) -> io::Result<Option<T>> {
    note_index_query("visit_status");
    crate::ledger_index::visit_status(path, visit)
}

#[track_caller]
pub fn find_event(path: &Path, event_id: &str) -> io::Result<Option<Event>> {
    note_index_query("find_event");
    crate::ledger_index::find_event(path, event_id)
}

#[track_caller]
pub fn find_idempotent(
    path: &Path,
    kind: &str,
    by: &str,
    client_id: &str,
) -> io::Result<Option<Event>> {
    note_index_query("find_idempotent");
    crate::ledger_index::find_idempotent(path, kind, by, client_id)
}

#[track_caller]
pub fn find_relay(path: &Path, source_event_id: &str) -> io::Result<Option<Event>> {
    note_index_query("find_relay");
    crate::ledger_index::find_relay(path, source_event_id)
}

// An operator can audit an isolated replay for any remaining generic Event
// index query. This emits only public source locations, never ledger content.
#[track_caller]
fn note_index_query(api: &str) {
    if std::env::var_os("CCCC_LEDGER_INDEX_PROBE").is_some_and(|value| value == "1") {
        let caller = std::panic::Location::caller();
        cccc_runtime::diagnostic(format_args!(
            "CCCC_EVENT_INDEX_QUERY {}",
            serde_json::json!({"api":api,"file":caller.file(),"line":caller.line()})
        ));
    }
}

fn read_after_cursor(path: &Path, cursor: Option<&str>, group_id: &str) -> io::Result<Vec<Event>> {
    let mut newest_first = Vec::new();
    for source in source_paths(path)?.iter().rev() {
        let mut events = read_source_reverse(source, usize::MAX, None, group_id, cursor)?;
        let found = cursor.is_some_and(|id| events.last().is_some_and(|event| event.id == id));
        if found {
            events.pop();
        }
        newest_first.extend(events);
        if found {
            newest_first.reverse();
            return Ok(newest_first);
        }
    }
    if cursor.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "cannot resume rotated ledger: previous event is missing",
        ));
    }
    newest_first.reverse();
    Ok(newest_first)
}

fn read_source_reverse(
    path: &Path,
    limit: usize,
    kind: Option<&str>,
    group_id: &str,
    stop_at: Option<&str>,
) -> io::Result<Vec<Event>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    if is_gzip(path) {
        return read_gzip_tail(path, limit, kind, group_id, stop_at);
    }

    let mut events = Vec::with_capacity(limit.min(1024));
    let _ = reverse::visit_source_newest_first(path, group_id, &mut |event| {
        if !event_matches_kind(&event, kind) {
            return ControlFlow::Continue(());
        }
        let reached_cursor = stop_at == Some(event.id.as_str());
        events.push(event);
        if reached_cursor || events.len() >= limit {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })?;
    Ok(events)
}

fn read_gzip_tail(
    path: &Path,
    limit: usize,
    kind: Option<&str>,
    group_id: &str,
    stop_at: Option<&str>,
) -> io::Result<Vec<Event>> {
    let mut reader = BufReader::new(GzDecoder::new(File::open(path)?));
    let mut retained = VecDeque::with_capacity(limit.min(1024));
    let mut reached_cursor = stop_at.is_none();
    let mut line = Vec::new();
    let mut line_no = 0usize;
    while reader.read_until(b'\n', &mut line)? > 0 {
        line_no += 1;
        let raw = trim_ascii(&line);
        if !raw.is_empty()
            && let Some(event) = decode_event_line(raw, path, line_no, group_id)
            && event_matches_kind(&event, kind)
        {
            if stop_at == Some(event.id.as_str()) {
                reached_cursor = true;
                retained.clear();
            }
            if !reached_cursor {
                line.clear();
                continue;
            }
            if retained.len() == limit {
                retained.pop_front();
            }
            retained.push_back(event);
        }
        line.clear();
    }
    if !reached_cursor {
        // This compressed segment is entirely after the cursor. Decode it once
        // more for delivery; the first pass retained no historical prefix.
        return read_gzip_tail(path, limit, kind, group_id, None);
    }
    Ok(retained.into_iter().rev().collect())
}

fn trim_ascii(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

fn event_matches_kind(event: &Event, kind: Option<&str>) -> bool {
    match kind.map(str::trim).filter(|value| !value.is_empty()) {
        None => true,
        Some("chat") => event.kind == "chat.message",
        Some(expected) => event.kind == expected,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;

    #[test]
    fn appends_and_reads_events() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("append");
        append(&path, &Event::new("chat.message", "g_test")).expect("append");
        let events = tail(&path, 1).expect("tail");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, "chat.message");
    }

    #[test]
    fn append_separates_an_invalid_unterminated_tail() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let partial = br#"{"v":1,"id":"crash-tail""#;
        std::fs::write(&path, partial).expect("partial tail");
        let event = Event::new("chat.message", "g_test");

        append(&path, &event).expect("append after partial tail");

        let raw = std::fs::read(&path).expect("ledger");
        assert!(raw.starts_with(&[partial.as_slice(), b"\n"].concat()));
        assert_eq!(
            read_all_uncached(&path).expect("read separated append"),
            vec![event]
        );
    }

    #[test]
    fn append_preserves_a_complete_unterminated_event() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("group.create", "g_test");
        std::fs::write(&path, serde_json::to_vec(&first).expect("encode first"))
            .expect("unterminated first event");
        let second = Event::new("chat.message", "g_test");

        append(&path, &second).expect("append after complete unterminated event");

        assert_eq!(
            read_all_uncached(&path).expect("read both events"),
            vec![first, second]
        );
    }

    #[test]
    fn failed_retry_rolls_back_partial_bytes_when_the_event_already_exists() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let event = Event::new("chat.message", "g_test");
        append(&path, &event).expect("initial append");
        let original = std::fs::read(&path).expect("original ledger");

        let error = append_with(&path, &event, |file, encoded| {
            file.write_all(&encoded[..encoded.len() / 2])?;
            Err(io::Error::other("injected partial write failure"))
        })
        .expect_err("partial retry must fail");

        assert!(error.to_string().contains("injected partial write failure"));
        assert_eq!(
            std::fs::read(&path).expect("rolled back ledger"),
            original,
            "a historical matching event must not make a partial retry look committed"
        );
        assert_eq!(
            read_all_uncached(&path).expect("read rolled back ledger"),
            vec![event]
        );
    }

    #[test]
    fn failed_sync_is_success_when_this_attempt_wrote_the_exact_event() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let event = Event::new("chat.message", "g_test");

        append_with(&path, &event, |file, encoded| {
            file.write_all(encoded)?;
            Err(io::Error::other("injected sync failure"))
        })
        .expect("exact appended bytes are committed");

        assert_eq!(
            read_all_uncached(&path).expect("read committed ledger"),
            vec![event]
        );
    }

    #[test]
    fn forward_reads_wait_for_an_in_progress_append() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let event = Event::new("chat.message", "g_test");
        let encoded = serde_json::to_vec(&event).expect("encode event");
        let split = encoded.len() / 2;
        let mut writer = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .expect("open ledger");
        writer.lock_exclusive().expect("lock writer");
        writer.write_all(&encoded[..split]).expect("partial append");
        writer.flush().expect("flush partial append");

        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let read_path = path.clone();
        let reader = std::thread::spawn(move || {
            sender.send(read_all(&read_path)).expect("send read result");
        });
        std::thread::sleep(std::time::Duration::from_millis(30));
        assert!(
            receiver.try_recv().is_err(),
            "reader observed a partial append"
        );

        writer.write_all(&encoded[split..]).expect("finish append");
        writer.write_all(b"\n").expect("append newline");
        writer.flush().expect("flush complete append");
        FileExt::unlock(&writer).expect("unlock writer");
        let events = receiver
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("reader completed")
            .expect("read ledger");
        reader.join().expect("join reader");
        assert_eq!(events, vec![event]);
    }

    #[test]
    fn tail_waits_for_a_rotation_in_progress() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_fixture");
        append(&path, &first).expect("first event");

        // Compaction holds the writer lock while it renames the active file.
        let rotation = acquire_writer_lock(&path).expect("writer lock");
        let reader_path = path.clone();
        let reader = std::thread::spawn(move || tail(&reader_path, 10));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(
            !reader.is_finished(),
            "tail must not read sources while a rotation holds the ledger"
        );
        FileExt::unlock(&rotation).expect("finish rotation");
        drop(rotation);
        let events = reader.join().expect("reader thread").expect("tail");
        assert_eq!(events, vec![first]);
    }

    #[test]
    fn filtered_tail_reads_from_end_and_reports_more_matches() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        for kind in [
            "chat.message",
            "actor.activity",
            "chat.message",
            "mail.read",
            "chat.message",
        ] {
            append(&path, &Event::new(kind, "g_test")).expect("append");
        }

        let (events, has_more) = tail_filtered(&path, 2, Some("chat")).expect("filtered tail");

        assert!(has_more);
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|event| event.kind == "chat.message"));
        assert!(events[0].ts <= events[1].ts);
    }

    #[test]
    fn filtered_tail_only_reads_archives_when_active_file_is_insufficient() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments");
        let archived = segments.join("ledger.0001.jsonl");
        append(&archived, &Event::new("chat.message", "g_test")).expect("append archive");
        append(&path, &Event::new("actor.activity", "g_test")).expect("append activity");
        append(&path, &Event::new("chat.message", "g_test")).expect("append active");

        let (events, has_more) = tail_filtered(&path, 2, Some("chat")).expect("filtered tail");

        assert!(!has_more);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, "chat.message");
        assert_eq!(events[1].kind, "chat.message");
    }

    #[test]
    fn events_after_returns_reconnect_replay_in_order() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_test");
        let second = Event::new("chat.message", "g_test");
        let third = Event::new("chat.message", "g_test");
        append(&path, &first).expect("append first");
        append(&path, &second).expect("append second");
        append(&path, &third).expect("append third");

        let replay = events_after(&path, &first.id, 10).expect("events after");

        assert_eq!(
            replay.iter().map(|event| &event.id).collect::<Vec<_>>(),
            vec![&second.id, &third.id]
        );
    }

    #[test]
    fn cached_index_observes_api_appends() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_test");
        let second = Event::new("chat.message", "g_test");
        append(&path, &first).expect("append first");
        assert_eq!(read_all(&path).expect("warm index").len(), 1);

        append(&path, &second).expect("append second");

        let events = read_all(&path).expect("read incrementally updated index");
        assert_eq!(events.len(), 2);
        assert_eq!(find_event(&path, &second.id).expect("find"), Some(second));
    }

    #[test]
    fn cached_index_invalidates_after_external_write() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let first = Event::new("chat.message", "g_test");
        let external = Event::new("actor.activity", "g_test");
        append(&path, &first).expect("append first");
        assert_eq!(read_all(&path).expect("warm index").len(), 1);
        let mut file = OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open externally");
        serde_json::to_writer(&mut file, &external).expect("write external event");
        file.write_all(b"\n").expect("write newline");
        file.sync_data().expect("sync external event");

        let events = read_all(&path).expect("read invalidated index");
        assert_eq!(events.len(), 2);
        assert_eq!(events[1], external);
    }

    #[test]
    fn follower_snapshot_waits_for_the_actual_writer_lock() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("initial");
        let event = Event::new("chat.message", "g_test");
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let mut reader = None;
        let mut early_result = None;
        append_with(&path, &event, |file, encoded| {
            file.write_all(&encoded[..encoded.len() / 2])?;
            let path = path.clone();
            reader = Some(std::thread::spawn(move || {
                ready_tx.send(()).expect("reader ready");
                result_tx
                    .send(LedgerFollower::at_end(&path))
                    .expect("snapshot result");
            }));
            ready_rx.recv().expect("reader started");
            early_result = result_rx
                .recv_timeout(std::time::Duration::from_millis(50))
                .ok();
            file.write_all(&encoded[encoded.len() / 2..])?;
            file.sync_data()
        })
        .expect("finish append");
        let was_early = early_result.is_some();
        let (mut follower, cursor) = early_result
            .unwrap_or_else(|| {
                result_rx
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .expect("snapshot completed")
            })
            .expect("snapshot");
        reader.expect("reader").join().expect("join");
        assert!(!was_early, "snapshot observed an incomplete actual append");
        assert_eq!(cursor, Some(event.id));
        assert!(follower.poll(&path).expect("subsequent poll").is_empty());
    }

    #[test]
    fn a_busy_group_does_not_block_established_follower_polling() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("initial");
        let (mut follower, _) = LedgerFollower::at_end(&path).expect("follower");
        let lock = acquire_writer_lock(&path).expect("busy writer");
        let (sender, receiver) = std::sync::mpsc::channel();
        let next_path = path.clone();
        let reader = std::thread::spawn(move || {
            let result = follower.poll(&next_path);
            sender.send((follower, result)).expect("poll result");
        });
        let early = receiver
            .recv_timeout(std::time::Duration::from_secs(1))
            .ok();
        drop(lock);
        let was_blocked = early.is_none();
        let (mut follower, result) = early.unwrap_or_else(|| {
            receiver
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("poll after release")
        });
        reader.join().expect("join");
        assert!(!was_blocked, "busy group blocked polling");
        assert!(result.expect("deferred poll").is_empty());
        let event = Event::new("chat.message", "g_test");
        append(&path, &event).expect("append after contention");
        assert_eq!(follower.poll(&path).expect("retry"), vec![event]);
    }

    #[test]
    fn ledger_access_never_recreates_a_removed_group_directory() {
        let temp = tempfile::tempdir().expect("tempdir");
        let group = temp.path().join("g_test");
        let path = group.join("ledger.jsonl");
        std::fs::create_dir(&group).expect("group");
        append(&path, &Event::new("group.create", "g_test")).expect("append");
        let mut follower = LedgerFollower::default();
        follower.poll(&path).expect("follow");
        // Deletion renames the Group away while this follower still holds its path.
        std::fs::rename(&group, temp.path().join(".g_test.deleting")).expect("delete");

        let not_found = |result: io::Result<()>, access: &str| {
            let error = result.expect_err(access);
            assert_eq!(error.kind(), io::ErrorKind::NotFound, "{access}: {error}");
            assert!(!group.exists(), "{access} recreated the Group directory");
        };
        not_found(follower.poll(&path).map(drop), "poll");
        not_found(LedgerFollower::at_end(&path).map(drop), "at_end");
        not_found(acquire_reader_lock(&path).map(drop), "reader lock");
        not_found(tail(&path, 1).map(drop), "tail");
        not_found(
            append(&path, &Event::new("chat.message", "g_test")),
            "append",
        );
    }

    #[test]
    fn follower_starts_at_end_and_only_returns_appended_events() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("append initial");

        let mut follower = LedgerFollower::default();
        assert!(follower.poll(&path).expect("initial poll").is_empty());
        assert!(follower.poll(&path).expect("unchanged poll").is_empty());

        append(&path, &Event::new("chat.message", "g_test")).expect("append message");
        let events = follower.poll(&path).expect("changed poll");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, "chat.message");
    }

    #[test]
    fn follower_returns_an_entire_burst_without_a_tail_window() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let mut follower = LedgerFollower::default();
        follower.poll(&path).expect("initialize follower");
        for _ in 0..75 {
            append(&path, &Event::new("chat.message", "g_test")).expect("append");
        }

        assert_eq!(follower.poll(&path).expect("burst").len(), 75);
    }

    #[test]
    fn follower_retries_an_unterminated_partial_tail() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("append initial");
        let mut follower = LedgerFollower::default();
        follower.poll(&path).expect("initialize follower");
        let event = Event::new("chat.message", "g_test");
        let encoded = serde_json::to_vec(&event).expect("encode event");
        let split = encoded.len() / 2;
        let mut writer = OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open external writer");

        writer
            .write_all(&encoded[..split])
            .expect("write partial event");
        writer.flush().expect("flush partial event");
        assert!(follower.poll(&path).expect("poll partial event").is_empty());

        writer.write_all(&encoded[split..]).expect("complete event");
        writer.write_all(b"\n").expect("terminate event");
        writer.flush().expect("flush complete event");
        assert_eq!(
            follower.poll(&path).expect("poll complete event"),
            vec![event]
        );
    }

    #[test]
    fn follower_does_not_replay_after_truncation() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("append initial");
        append(&path, &Event::new("chat.message", "g_test")).expect("append message");

        let mut follower = LedgerFollower::default();
        follower.poll(&path).expect("initial poll");
        std::fs::write(&path, "").expect("truncate");
        assert!(follower.poll(&path).expect("truncated poll").is_empty());

        append(&path, &Event::new("chat.message", "g_test")).expect("append after truncate");
        let events = follower.poll(&path).expect("poll after truncate");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, "chat.message");
    }

    #[test]
    fn follower_continues_from_active_ledger_after_rotation() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        append(&path, &Event::new("group.create", "g_test")).expect("append initial");

        let mut follower = LedgerFollower::default();
        follower.poll(&path).expect("initial poll");
        append(&path, &Event::new("chat.message", "g_test")).expect("append before rotation");

        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments");
        std::fs::rename(&path, segments.join("ledger.0001.jsonl")).expect("rotate");
        File::create(&path).expect("new active ledger");

        let events = follower.poll(&path).expect("poll after rotation");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, "chat.message");
    }

    #[test]
    fn reads_python_gzip_segments_without_duplicate_plain_source() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments");
        let event = Event::new("chat.message", "g_test");
        let encoded = format!("{}\n", serde_json::to_string(&event).expect("event"));
        let plain = segments.join("ledger.20260101T000000Z.000001.jsonl");
        std::fs::write(&plain, &encoded).expect("plain segment");
        let gzip = plain.with_extension("jsonl.gz");
        let mut encoder =
            GzEncoder::new(File::create(&gzip).expect("gzip"), Compression::default());
        encoder.write_all(encoded.as_bytes()).expect("gzip data");
        encoder.finish().expect("finish gzip");
        File::create(&path).expect("active ledger");

        let events = read_all(&path).expect("read all");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, event.id);
    }

    fn write_segment_event(path: &Path, event: &Event) {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string(event).expect("event JSON")),
        )
        .expect("write segment event");
    }

    #[test]
    fn segment_order_follows_sequence_when_timestamps_go_backwards() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments");
        let events: [Event; 4] = std::array::from_fn(|_| Event::new("chat.message", "g_test"));
        for (name, event) in [
            "ledger.20261110T000002Z.000001.jsonl",
            "ledger.20261110T000001Z.000002.jsonl",
            "ledger.20261110T000001Z.000003.jsonl",
        ]
        .into_iter()
        .zip(&events)
        {
            write_segment_event(&segments.join(name), event);
        }
        write_segment_event(&path, &events[3]);
        let expected = events
            .iter()
            .map(|event| event.id.clone())
            .collect::<Vec<_>>();
        let ids = |events: Vec<Event>| events.into_iter().map(|event| event.id).collect::<Vec<_>>();

        assert_eq!(ids(read_all(&path).expect("all events")), expected);
        assert_eq!(ids(tail(&path, 2).expect("last events")), expected[2..]);
        let mut snapshot_ids = Vec::new();
        visit_snapshot_oldest_first(&path, |event| {
            snapshot_ids.push(event.id);
            ControlFlow::Continue(())
        })
        .expect("snapshot events");
        assert_eq!(snapshot_ids, expected);
    }

    #[test]
    fn segment_order_keeps_unsequenced_and_duplicate_sequence_sources() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("ledger.jsonl");
        let segments = temp.path().join("state/ledger/segments");
        std::fs::create_dir_all(&segments).expect("segments");
        let events: [Event; 4] = std::array::from_fn(|_| Event::new("chat.message", "g_test"));
        for (name, event) in [
            "ledger.zzz.jsonl",
            "ledger.20261110T000001Z.000001.jsonl",
            "ledger.20261110T000002Z.000001.jsonl",
        ]
        .into_iter()
        .zip(&events)
        {
            write_segment_event(&segments.join(name), event);
        }
        write_segment_event(&path, &events[3]);

        assert_eq!(
            read_all(&path)
                .expect("each source remains readable")
                .into_iter()
                .map(|event| event.id)
                .collect::<Vec<_>>(),
            events
                .iter()
                .map(|event| event.id.clone())
                .collect::<Vec<_>>()
        );
    }
}
