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
