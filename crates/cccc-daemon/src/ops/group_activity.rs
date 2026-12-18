//! Per-member counts from the ledger and the task board, for a team review.
//! They are leads: what a number stands for has to be read before concluding
//! anything about a member. An Actor counts only the messages it may read, so
//! the counts reveal no private exchange between the user and another member.

use std::collections::HashMap;

use cccc_contracts::DaemonRequest;
use cccc_core::context::ContextStore;
use cccc_core::ledger::{ActivityEntry, ActivityKind};
use cccc_core::{GroupDoc, HomeLayout, actors, inbox, ledger, permissions};
use chrono::{Duration, SecondsFormat, Utc};
use serde_json::{Value, json};

use crate::dispatch::{OpError, OpResult, object, required_arg, store, string_arg};

const DEFAULT_DAYS: i64 = 14;
const MAX_DAYS: i64 = 365;

#[derive(Default)]
struct Counts {
    messages_sent: u64,
    messages_to_user: u64,
    scheduled_notices: u64,
    last_message_at: String,
}

impl Counts {
    fn record_message(&mut self, ts: &str, to: &[String]) {
        self.messages_sent += 1;
        self.last_message_at.clear();
        self.last_message_at.push_str(ts);
        let to_user = to.iter().any(|item| item == "user");
        self.messages_to_user += u64::from(to_user);
    }
}

pub(super) fn activity(home: &HomeLayout, request: &DaemonRequest) -> OpResult {
    let group_id = required_arg(request, "group_id")?;
    let group = super::context::load_group(home, &group_id)?;
    let by = string_arg(request, "by").unwrap_or_else(|| "user".into());
    permissions::require_group(&group, &by).map_err(OpError::invalid)?;
    let days = window_days(request)?;
    let since = (Utc::now() - Duration::days(days)).to_rfc3339_opts(SecondsFormat::Secs, true);

    let path = store(home)?
        .ledger_path(&group.group_id)
        .map_err(OpError::io)?;
    let counts = ledger::inspect_activity(&path, |entries, generations| {
        count_entries(&group, entries, generations, &by, &since)
    })
    .map_err(OpError::io)?;
    let context = ContextStore::new(home.clone())
        .and_then(|contexts| contexts.load(&group.group_id))
        .map_err(OpError::io)?;

    let members = actors::visible(&group)
        .map(|actor| {
            let tasks_open = context
                .tasks
                .iter()
                .filter(|task| task.get("assignee").and_then(Value::as_str) == Some(&actor.id))
                .filter_map(|task| task.get("status").and_then(Value::as_str))
                .filter(|status| matches!(*status, "planned" | "active"))
                .count();
            let mut row = counts_json(counts.get(&actor.id));
            row["actor_id"] = Value::String(actor.id.clone());
            row["tasks_open"] = json!(tasks_open);
            row
        })
        .collect::<Vec<_>>();
    object(json!({
        "days": days,
        "since": since,
        "user": counts_json(counts.get("user")),
        "members": members,
    }))
}

fn window_days(request: &DaemonRequest) -> Result<i64, OpError> {
    let Some(value) = request.args.get("days") else {
        return Ok(DEFAULT_DAYS);
    };
    value
        .as_i64()
        .filter(|days| (1..=MAX_DAYS).contains(days))
        .ok_or_else(|| {
            OpError::new(
                "invalid_args",
                format!("days must be an integer from 1 to {MAX_DAYS}"),
            )
        })
}

fn count_entries(
    group: &GroupDoc,
    entries: &[ActivityEntry],
    generations: &HashMap<String, usize>,
    reader: &str,
    since: &str,
) -> HashMap<String, Counts> {
    // An event before an Actor's current generation belongs to a former registration.
    let current = |actor_id: &str, index: usize| {
        generations
            .get(actor_id)
            .is_none_or(|generation| index >= *generation)
    };
    let readable = |by: &str, to: &[String]| {
        reader == "user" || by == reader || inbox::chat_is_for_actor(group, by, to, reader)
    };
    let mut counts = HashMap::<String, Counts>::new();
    for entry in entries {
        let index = entry.position;
        if entry.ts.as_str() < since || !current(reader, index) {
            continue;
        }
        match &entry.kind {
            ActivityKind::ChatMessage { by, to } if current(by, index) && readable(by, to) => {
                counts
                    .entry(by.clone())
                    .or_default()
                    .record_message(&entry.ts, to);
            }
            ActivityKind::ScheduledNotice { target_actor_id }
                if current(target_actor_id, index) =>
            {
                counts
                    .entry(target_actor_id.clone())
                    .or_default()
                    .scheduled_notices += 1;
            }
            _ => {}
        }
    }
    counts
}

fn counts_json(counts: Option<&Counts>) -> Value {
    let default = Counts::default();
    let counts = counts.unwrap_or(&default);
    json!({
        "messages_sent": counts.messages_sent,
        "messages_to_user": counts.messages_to_user,
        "scheduled_notices": counts.scheduled_notices,
        "last_message_at": counts.last_message_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cccc_contracts::{Actor, Event};

    #[test]
    fn activity_reads_warm_projection_without_decoding_ledger() {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path()).expect("layout");
        let group_store = store(&home).expect("store");
        let mut group = group_store.create("activity", "").expect("group");
        actors::add(&mut group, Actor::new("peer1")).expect("add peer1");
        group_store.save(&group).expect("save group");
        let path = group_store.ledger_path(&group.group_id).expect("ledger");

        let mut msg = Event::new("chat.message", &group.group_id);
        msg.by = "peer1".into();
        msg.data = json!({"to": ["user"], "text": "hello"})
            .as_object()
            .cloned()
            .expect("msg data");
        ledger::append(&path, &msg).expect("append msg");

        let mut notice = Event::new("system.notify", &group.group_id);
        notice.by = "system".into();
        notice.data = json!({
            "kind": "automation",
            "target_actor_id": "peer1",
            "context": {"run_kind": "scheduled"}
        })
        .as_object()
        .cloned()
        .expect("notice data");
        ledger::append(&path, &notice).expect("append notice");

        let request: DaemonRequest = serde_json::from_value(json!({
            "op": "group_activity",
            "args": {"group_id": group.group_id}
        }))
        .expect("request");

        let first = activity(&home, &request).expect("warm activity");
        assert_eq!(first["members"][0]["messages_sent"], 1);
        assert_eq!(first["members"][0]["messages_to_user"], 1);
        assert_eq!(first["members"][0]["scheduled_notices"], 1);

        let decoded_before = ledger::snapshot_decoded_records();
        let second = activity(&home, &request).expect("cached activity");
        assert_eq!(second["members"][0]["messages_sent"], 1);
        assert_eq!(ledger::snapshot_decoded_records(), decoded_before);

        let mut msg2 = Event::new("chat.message", &group.group_id);
        msg2.by = "peer1".into();
        msg2.data = json!({"to": ["user"], "text": "second"})
            .as_object()
            .cloned()
            .expect("msg2 data");
        ledger::append(&path, &msg2).expect("append msg2");

        let third = activity(&home, &request).expect("updated activity");
        assert_eq!(third["members"][0]["messages_sent"], 2);
        assert_eq!(ledger::snapshot_decoded_records(), decoded_before);
    }
}
