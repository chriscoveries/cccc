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
