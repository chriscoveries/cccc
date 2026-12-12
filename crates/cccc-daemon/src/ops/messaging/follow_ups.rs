//! Daemon side of follow-up sequences: validation on send, release of due
//! parts after appends and on the automation tick, wake suppression for
//! intermediate replies, and one stall notice per overdue part.
//!
//! Unreleased parts are not events: they live in part 1's `follow_ups` data
//! and are appended as ordinary chat messages only when released. See
//! `cccc_core::follow_ups` for the ledger projection that decides release.

pub(crate) mod index;

use cccc_contracts::{DaemonRequest, Event};
use cccc_core::{GroupDoc, HomeLayout};

use serde_json::{Map, Value, json};

use crate::dispatch::OpError;
use crate::ops::actor_delivery;

/// Host-written marker on an intermediate reply: the actor not to wake for it.
/// Always stripped from caller data before the daemon decides it applies.
const SUPPRESS_WAKE_FOR: &str = "_cccc_follow_up_suppress_wake_for";

fn recipients_of(data: &Map<String, Value>) -> Vec<String> {
    data.get("to")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// Validate and normalize a send's follow-up parts, after recipients have
/// been resolved to concrete actor ids. Only part 1 carries `follow_ups`;
/// caller-supplied release markers are dropped, since releases are appended
/// by the daemon alone.
pub(super) fn prepare(data: &mut Map<String, Value>) -> Result<(), OpError> {
    data.remove(SUPPRESS_WAKE_FOR);
    data.remove("follow_up_of");
    data.remove("part");
    let Some(raw) = data.get("follow_ups").filter(|value| !value.is_null()) else {
        data.remove("follow_up_final_mode");
        return Ok(());
    };
    let parts = cccc_contracts::follow_ups::parse(Some(raw))
        .map_err(|error| OpError::new("invalid_follow_ups", error))?;
    let to = recipients_of(data);
    let dst = data.get("dst_group_id").and_then(Value::as_str);
    cccc_contracts::follow_ups::check_recipients(&to, dst)
        .map_err(|error| OpError::new("invalid_follow_ups", error))?;
    let normalized = serde_json::to_value(&parts)
        .map_err(|error| OpError::new("invalid_follow_ups", error.to_string()))?;
    data.insert("follow_ups".into(), normalized);
    // The reply obligation belongs to the final part only: part 1 travels as
    // an ordinary send, and a mail sequence's final part stays mail.
    match data.get("message_mode").and_then(Value::as_str) {
        Some("request_reply") => {
            data.insert("follow_up_final_mode".into(), json!("request_reply"));
            data.insert("message_mode".into(), json!("send"));
        }
        Some("mail") => {
            data.insert("follow_up_final_mode".into(), json!("mail"));
        }
        _ => {
            data.remove("follow_up_final_mode");
        }
    }
    Ok(())
}

/// Stamp an intermediate reply before it is appended, so every delivery
/// path (live dispatch and the unread refill alike) skips exactly one wake:
/// the sequence sender's. The reply stays visible in history and Inbox.
pub(super) fn mark_intermediate_reply(
    home: &HomeLayout,
    group_id: &str,
    by: &str,
    data: &mut Map<String, Value>,
) {
    let Some(parent) = data
        .get("reply_to")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        return;
    };
    let text = data.get("text").and_then(Value::as_str).unwrap_or("");
    if let Ok(Some(sender)) = index::sender(home, group_id, &parent, by, text)
        && sender != by
    {
        data.insert(SUPPRESS_WAKE_FOR.into(), json!(sender));
    }
}

/// Whether automatic delivery of this event must not wake `actor_id`.
pub(crate) fn suppresses_wake_for(event: &Event, actor_id: &str) -> bool {
    event.data.get(SUPPRESS_WAKE_FOR).and_then(Value::as_str) == Some(actor_id)
}

/// Whether the wake of at least one addressed recipient is suppressed, for
/// fan-out paths that notify every recipient at once (idle Mail notices).
pub(super) fn suppresses_recipient_wake(event: &Event) -> bool {
    recipients_of(&event.data)
        .iter()
        .any(|recipient| suppresses_wake_for(event, recipient))
}

fn append_release(
    home: &HomeLayout,
    group: &GroupDoc,
    release: &cccc_core::follow_ups::Release,
    scope_key: String,
) -> Result<(), OpError> {
    let client_id = format!("follow-up:{}:{}", release.sequence_id, release.part);
    let mode = serde_json::to_value(release.message_mode).unwrap_or_else(|_| json!("send"));
    let mut data = Map::new();
    data.insert("text".into(), json!(release.text));
    data.insert("to".into(), json!([release.to]));
    data.insert("message_mode".into(), mode.clone());
    data.insert("format".into(), json!("plain"));
    data.insert("follow_up_of".into(), json!(release.sequence_id));
    data.insert("part".into(), json!(release.part));
    data.insert("client_id".into(), json!(client_id));
    super::super::message_metadata::add_sender_snapshot(group, &release.by, &mut data);
    let event = super::append_in_scope(
        home,
        &group.group_id,
        "chat.message",
        &release.by,
        data,
        scope_key,
        false,
    )?;
    if mode.as_str() == Some("mail") {
        super::super::automation_runtime::notify_idle_mail_recipients(home, group, &event);
    } else {
        let _ = actor_delivery::dispatch(home, group, &event);
    }
    Ok(())
}

/// A reply can release its next part immediately. The background pass
/// retries if this append or its subsequent read is interrupted.
pub(crate) fn release_due(home: &HomeLayout, group: &GroupDoc) {
    if let Ok(Some(due)) = index::prepare(home, &group.group_id) {
        let _ = due.apply(home, group, false);
    }
}

fn wake_stalled(
    home: &HomeLayout,
    group: &GroupDoc,
    stall: &cccc_core::follow_ups::Stall,
    total: usize,
) {
    let key = format!("{}:{}", stall.sequence_id, stall.waiting_on_part);
    let mut args = Map::new();
    args.insert("group_id".into(), json!(group.group_id));
    args.insert("by".into(), json!("system"));
    args.insert("kind".into(), json!("follow_up_stalled"));
    args.insert("title".into(), json!("Follow-up sequence stalled"));
    args.insert(
        "text".into(),
        json!(format!(
            "Follow-up sequence stalled at part {}/{total}: no reply within its timeout.",
            stall.waiting_on_part
        )),
    );
    args.insert("target_actor_id".into(), json!(stall.sender));
    args.insert("related_event_id".into(), json!(stall.sequence_id));
    args.insert("follow_up_stall".into(), json!(key));
    let request = DaemonRequest {
        v: 1,
        op: "system_notify".into(),
        args,
    };
    if let Err(error) = super::send(home, &request, "system.notify") {
        tracing::warn!(
            message = %error.message,
            sequence_id = %stall.sequence_id,
            "follow-up stall notice failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(value: Value) -> Map<String, Value> {
        value.as_object().cloned().expect("object")
    }

    fn event(id: &str, by: &str, value: Value) -> Event {
        let mut event = Event::new("chat.message", "g_test");
        event.id = id.into();
        event.by = by.into();
        event.data = data(value);
        event
    }

    fn intermediate_sender(events: &[Event], parent: &str, by: &str, text: &str) -> Option<String> {
        cccc_core::follow_ups::FollowUps::from_events(events)
            .intermediate_sender(parent, by, text)
            .map(str::to_owned)
    }

    fn sequence() -> Vec<Event> {
        vec![
            event(
                "p1",
                "alice",
                json!({"text":"one","to":["bob"],"message_mode":"send",
                       "follow_ups":[{"text":"two","stop_if":"abort"},{"text":"three"}]}),
            ),
            event("reply", "bob", json!({"reply_to":"p1","text":"done"})),
            event(
                "p2",
                "alice",
                json!({"text":"two","to":["bob"],"message_mode":"send",
                       "follow_up_of":"p1","part":2}),
            ),
        ]
    }

    #[test]
    fn prepare_normalizes_parts_and_moves_the_obligation_to_the_final_part() {
        let mut send = data(json!({"to":["bob"],"message_mode":"request",
            "follow_ups":["two",{"text":"three","only_if":"ok"}]}));
        send.insert("message_mode".into(), json!("request_reply"));
        prepare(&mut send).expect("prepare");
        assert_eq!(send["message_mode"], json!("send"));
        assert_eq!(send["follow_up_final_mode"], json!("request_reply"));
        assert_eq!(send["follow_ups"][0], json!({"text":"two"}));
        assert_eq!(send["follow_ups"][1]["only_if"], json!("ok"));
    }

    #[test]
    fn prepare_rejects_multi_recipient_and_cross_group_sequences() {
        for value in [
            json!({"to":["bob","carol"],"message_mode":"send","follow_ups":["two"]}),
            json!({"to":["user"],"message_mode":"send","follow_ups":["two"]}),
            json!({"to":["bob"],"message_mode":"send","follow_ups":["two"],
                   "dst_group_id":"g_other"}),
            json!({"to":["bob"],"message_mode":"send","follow_ups":[]}),
        ] {
            assert!(prepare(&mut data(value)).is_err());
        }
    }

    #[test]
    fn prepare_strips_caller_release_markers() {
        let mut send = data(json!({"to":["bob"],"message_mode":"send",
            "follow_up_of":"p1","part":2,"_cccc_follow_up_suppress_wake_for":"alice"}));
        prepare(&mut send).expect("prepare");
        assert!(!send.contains_key("follow_up_of"));
        assert!(!send.contains_key("part"));
        assert!(!send.contains_key(SUPPRESS_WAKE_FOR));
    }

    #[test]
    fn only_non_stopping_replies_to_non_final_parts_suppress_the_sender_wake() {
        let events = sequence();
        // Part 1 of 3, ordinary answer: suppressed for alice.
        assert_eq!(
            intermediate_sender(&events, "p1", "bob", "done").as_deref(),
            Some("alice")
        );
        // stop_if of part 2 matches: alice wakes.
        assert_eq!(
            intermediate_sender(&events, "p1", "bob", "please ABORT"),
            None
        );
        // Part 2 of 3 is still intermediate once released.
        assert_eq!(
            intermediate_sender(&events, "p2", "bob", "done").as_deref(),
            Some("alice")
        );
        // Anyone but the recipient never suppresses.
        assert_eq!(intermediate_sender(&events, "p1", "carol", "done"), None);
        // A reply to the final part wakes normally.
        let mut done = sequence();
        done.push(event(
            "p3",
            "alice",
            json!({"text":"three","to":["bob"],"follow_up_of":"p1","part":3}),
        ));
        assert_eq!(intermediate_sender(&done, "p3", "bob", "done"), None);
    }

    #[test]
    fn a_cancelled_sequence_wakes_normally() {
        let mut events = sequence();
        let mut cancel = Event::new("chat.reply_request.cancelled", "g_test");
        cancel.data = data(json!({"source_event_id":"p2"}));
        events.push(cancel);
        assert_eq!(intermediate_sender(&events, "p1", "bob", "done"), None);
    }

    #[test]
    fn suppression_is_scoped_to_the_sequence_sender() {
        let marked = event(
            "r1",
            "bob",
            json!({"text":"done","to":["alice"],"reply_to":"p1",
                   "_cccc_follow_up_suppress_wake_for":"alice"}),
        );
        assert!(suppresses_wake_for(&marked, "alice"));
        assert!(!suppresses_wake_for(&marked, "bob"));
    }
}
