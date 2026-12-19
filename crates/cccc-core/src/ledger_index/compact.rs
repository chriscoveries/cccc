use cccc_contracts::Event;
use std::collections::{HashMap, VecDeque};

use crate::ledger::snapshot::Location;

pub(super) const MAX_CACHED_EVENTS: usize = 128;
pub(super) const SMALL_REBUILD_LRU_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CompactLocation {
    pub offset: u64,
    pub len: u32,
    pub source: u16,
}

impl CompactLocation {
    pub(super) fn from_location(loc: Location) -> Self {
        Self {
            offset: loc.offset,
            len: loc.end.saturating_sub(loc.offset) as u32,
            source: loc.source as u16,
        }
    }

    pub(super) fn to_location(self) -> Location {
        Location {
            source: self.source as usize,
            offset: self.offset,
            end: self.offset.saturating_add(self.len as u64),
        }
    }
}

pub(super) fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

pub(super) fn hash_client_key(kind: &str, by: &str, client_id: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for part in [
        kind.as_bytes(),
        &[0xff],
        by.as_bytes(),
        &[0xff],
        client_id.as_bytes(),
    ] {
        for &b in part {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct PositionIndex {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    buckets: HashMap<u64, u32>,
    collisions: Vec<(u64, u32)>,
}

impl PositionIndex {
    pub(super) fn with_capacity(events: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(events.saturating_mul(36)),
            ends: Vec::with_capacity(events),
            buckets: HashMap::with_capacity(events),
            collisions: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, id: &str, position: usize) -> u64 {
        let pos = position as u32;
        self.bytes.extend_from_slice(id.as_bytes());
        self.ends.push(self.bytes.len() as u32);
        let hash = hash_bytes(id.as_bytes());
        if let Some(existing) = self.buckets.get_mut(&hash) {
            if self.id_at(*existing as usize) == id {
                *existing = pos;
            } else if let Some(slot) = self
                .collisions
                .iter_mut()
                .find(|(h, p)| *h == hash && self.id_at(*p as usize) == id)
            {
                slot.1 = pos;
            } else {
                self.collisions.push((hash, pos));
            }
        } else {
            self.buckets.insert(hash, pos);
        }
        (id.len() as u64).saturating_add(20)
    }
    pub fn id_at(&self, position: usize) -> &str {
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
    pub fn get(&self, id: &str) -> Option<usize> {
        let hash = hash_bytes(id.as_bytes());
        let &first = self.buckets.get(&hash)?;
        if self.id_at(first as usize) == id {
            return Some(first as usize);
        }
        self.collisions
            .iter()
            .find(|(h, p)| *h == hash && self.id_at(*p as usize) == id)
            .map(|(_, p)| *p as usize)
    }
    pub fn contains_key(&self, id: &str) -> bool {
        self.get(id).is_some()
    }
    pub(super) fn prefix_positions(&self, from: usize, prefix: &str) -> Vec<usize> {
        let mut matched = Vec::new();
        for pos in from..self.ends.len() {
            if self.id_at(pos).starts_with(prefix) {
                matched.push(pos);
            }
        }
        matched
    }
    pub(super) fn shrink_to_fit(&mut self) {
        self.bytes.shrink_to_fit();
        self.ends.shrink_to_fit();
        self.buckets.shrink_to_fit();
        self.collisions.shrink_to_fit();
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StringPool {
    strings: Vec<Box<str>>,
    lookup: HashMap<Box<str>, u32>,
}

impl StringPool {
    pub(crate) fn intern(&mut self, value: &str) -> u32 {
        if let Some(&id) = self.lookup.get(value) {
            return id;
        }
        let id = self.strings.len() as u32;
        let boxed: Box<str>: value.into();
        self.strings.push(boxed.clone());
        self.lookup.insert(boxed, id);
        id
    }

    pub fn get(&self, id: u32) -> &str {
        self.strings.get(id as usize).map(Box::as_ref).unwrap_or("")
    }
    pub(crate) fn lookup_id(&self, value: &str) -> Option<u32> {
        self.lookup.get(value).copied()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    ChatMessage {
        by: u32,
        to_start: u32,
        to_len: u16,
    },
    ScheduledNotice {
        target_actor_id: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActivityEntry {
    pub position: u32,
    pub ts_start: u32,
    pub ts_len: u8,
    pub kind: ActivityKind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActivityProjection {
    pub pool: StringPool,
    pub to_pool: Vec<u32>,
    pub ts_bytes: Vec<u8>,
    pub entries: Vec<ActivityEntry>,
}
