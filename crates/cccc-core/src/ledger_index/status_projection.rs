use std::collections::{HashMap, HashSet};

use super::compact::{PositionIndex, StringPool};
use crate::inbox::ForemanTenures;

const OVERFLOW_KEY_BIT: u32 = 1 << 31;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactPairs {
    One(u32, u32),
    Many(Vec<(u32, u32)>),
}

impl CompactPairs {
    pub(super) fn insert_first(&mut self, sym: u32, pos: u32) -> u64 {
        match self {
            Self::One(s, _) if *s == sym => 0,
            Self::One(s, p) => {
                let first = (*s, *p);
                *self = Self::Many(vec![first, (sym, pos)]);
                24
            }
            Self::Many(items) => {
                if items.iter().any(|&(s, _)| s == sym) {
                    0
                } else {
                    items.push((sym, pos));
                    8
                }
            }
        }
    }

    pub(super) fn upsert_latest(&mut self, sym: u32, pos: u32) -> u64 {
        match self {
            Self::One(s, p) if *s == sym => {
                *p = pos;
                0
            }
            Self::One(s, p) => {
                let first = (*s, *p);
                *self = Self::Many(vec![first, (sym, pos)]);
                24
            }
            Self::Many(items) => {
                if let Some(existing) = items.iter_mut().find(|(s, _)| *s == sym) {
                    existing.1 = pos;
                    0
                } else {
                    items.push((sym, pos));
                    8
                }
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        let (one, slice) = match self {
            Self::One(s, p) => (Some((*s, *p)), &[][..]),
            Self::Many(items) => (None, items.as_slice()),
        };
        one.into_iter().chain(slice.iter().copied())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalRequestRecord {
    pub position: u32,
    pub group_id: u32,
    pub by: u32,
    pub ts_start: u32,
    pub ts_len: u8,
    pub to_start: u32,
    pub to_len: u16,
    pub targets_user: bool,
    pub addresses_chet: bool,
}

#[derive(Clone, Default)]
pub struct StatusProjection {
    pub pool: StringPool,
    pub to_pool: Vec<u32>,
    pub ts_bytes: Vec<u8>,
    pub local_requests: Vec<LocalRequestRecord>,
    pub(super) overflow_keys: HashMap<Box<str>, u32>,
    pub(super) replies: HashMap<u32, CompactPairs>,
    pub(super) cancellations: HashMap<u32, u32>,
    pub(super) deliveries: HashMap<u32, CompactPairs>,
    pub(super) connect_receipts: HashMap<u32, u32>,
    pub(super) web_model_deliveries: HashMap<u32, u32>,
    pub(super) retired_receipts: HashSet<u32>,
    pub actor_generation_identities: HashMap<String, String>,
    pub latest_imported_position: Option<usize>,
    pub foreman_tenures: ForemanTenures,
}

impl StatusProjection {
    pub(super) fn key_for_insert(&mut self, positions: &PositionIndex, id: &str) -> u32 {
        if let Some(pos) = positions.get(id) {
            return pos as u32;
        }
        if let Some(&key) = self.overflow_keys.get(id) {
            return key;
        }
        let key = OVERFLOW_KEY_BIT | (self.overflow_keys.len() as u32);
        self.overflow_keys.insert(id.into(), key);
        key
    }
    pub(super) fn key_for_lookup(&self, positions: &PositionIndex, id: &str) -> Option<u32> {
        positions
            .get(id)
            .map(|pos| pos as u32)
            .or_else(|| self.overflow_keys.get(id).copied())
    }
    pub(super) fn push_ts(&mut self, ts: &str) -> (u32, u8) {
        let start = self.ts_bytes.len() as u32;
        let capped = ts.len().min(u8::MAX as usize);
        self.ts_bytes.extend_from_slice(&ts.as_bytes()[..capped]);
        (start, capped as u8)
    }
    pub fn ts_str(&self, start: u32, len: u8) -> &str {
        let begin = start as usize;
        let end = begin.saturating_add(len as usize).min(self.ts_bytes.len());
        std::str::from_utf8(&self.ts_bytes[begin..end]).unwrap_or("")
    }
    pub fn to_tokens(&self, start: u32, len: u16) -> impl Iterator<Item = &str> {
        let begin = start as usize;
        let end = begin.saturating_add(len as usize).min(self.to_pool.len());
        self.to_pool[begin..end]
            .iter()
            .map(|&sym| self.pool.get(sym))
    }
    pub fn reply_position(
        &self,
        positions: &PositionIndex,
        source_event_id: &str,
        author: &str,
    ) -> Option<usize> {
        let key = self.key_for_lookup(positions, source_event_id)?;
        let author_id = self.pool.lookup_id(author)?;
        self.replies
            .get(&key)?
            .iter()
            .find_map(|(sym, pos)| (sym == author_id).then_some(pos as usize))
    }
    pub fn replies_for(&self, positions: &PositionIndex, id: &str) -> Option<&CompactPairs> {
        let key = self.key_for_lookup(positions, id)?;
        self.replies.get(&key)
    }
    pub fn cancellation_for(&self, positions: &PositionIndex, id: &str) -> Option<usize> {
        let key = self.key_for_lookup(positions, id)?;
        self.cancellations.get(&key).map(|&pos| pos as usize)
    }
    pub fn deliveries_for(&self, positions: &PositionIndex, id: &str) -> Option<&CompactPairs> {
        let key = self.key_for_lookup(positions, id)?;
        self.deliveries.get(&key)
    }
    pub fn connect_receipt_for(&self, positions: &PositionIndex, id: &str) -> Option<usize> {
        let key = self.key_for_lookup(positions, id)?;
        self.connect_receipts.get(&key).map(|&pos| pos as usize)
    }
    pub fn web_model_delivery_for(&self, positions: &PositionIndex, id: &str) -> Option<usize> {
        let key = self.key_for_lookup(positions, id)?;
        self.web_model_deliveries.get(&key).map(|&pos| pos as usize)
    }
    pub fn has_retired_receipt(&self, positions: &PositionIndex, id: &str) -> bool {
        self.key_for_lookup(positions, id)
            .is_some_and(|key| self.retired_receipts.contains(&key))
    }
    pub(super) fn shrink_to_fit(&mut self) {
        self.to_pool.shrink_to_fit();
        self.ts_bytes.shrink_to_fit();
        self.local_requests.shrink_to_fit();
        self.overflow_keys.shrink_to_fit();
        self.replies.shrink_to_fit();
        self.cancellations.shrink_to_fit();
        self.deliveries.shrink_to_fit();
        self.connect_receipts.shrink_to_fit();
        self.web_model_deliveries.shrink_to_fit();
        self.retired_receipts.shrink_to_fit();
    }
}
