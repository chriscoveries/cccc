//! One-time retirement of multipart messages. Called by the first writer
//! under the Group writer. The historical ledger is never rewritten.

use cccc_contracts::Event;
use cccc_core::{GroupDoc, GroupStore, HomeLayout, ledger};
use serde_json::{Value, json};
use std::collections::HashMap;

use crate::dispatch::OpError;
use crate::ops::{actor_delivery, message_metadata};

struct Pending {
    start: Event,
    recipient: String,
    current: String,
    released: usize,
    qualified: bool,
    closed: bool,
}

impl Pending {
    fn parts(&self) -> &[Value] {
        self.start.data["follow_ups"]
            .as_array()
            .expect("legacy array")
    }

    fn reply(&mut self, event: &Event, parent: &str) {
        if self.closed || self.qualified || self.current != parent || self.recipient != event.by {
            return;
        }
        let Some(next) = self.parts().get(self.released) else {
            return;
        };
        let text = event
            .data
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_lowercase();
        let matches = |needle: &str| text.contains(&needle.to_lowercase());
        let stopped = next
            .get("stop_if")
            .and_then(Value::as_str)
            .is_some_and(matches);
        self.qualified = next
            .get("only_if")
            .and_then(Value::as_str)
            .is_none_or(matches);
        self.closed = stopped;
    }
}

#[derive(Default)]
struct History {
    starts: Vec<Pending>,
    by_part: HashMap<String, usize>,
}

impl History {
    fn note(&mut self, event: Event) {
        let field = |key: &str| event.data.get(key).and_then(Value::as_str);
        if event.kind == "chat.reply_request.cancelled" {
            if let Some(index) = field("source_event_id").and_then(|id| self.by_part.get(id)) {
                self.starts[*index].closed = true;
            }
            return;
        }
        if event.kind == "system.notify"
            && event.by == "system"
            && let Some(id) =
                field("client_id").and_then(|key| key.strip_prefix("follow-ups-removed:"))
            && let Some(index) = self.by_part.get(id)
            && field("target_actor_id") == Some(self.starts[*index].start.by.as_str())
        {
            self.starts[*index].closed = true;
        }
        if event.kind != "chat.message" {
            return;
        }
        if event.data.get("follow_ups").is_some_and(Value::is_array) {
            let Some([Value::String(recipient)]) = event
                .data
                .get("to")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
            else {
                return;
            };
            if matches!(recipient.as_str(), "" | "user" | "@user" | "@all")
                || field("dst_group_id").is_some_and(|id| !id.is_empty())
            {
                return;
            }
            self.by_part.insert(event.id.clone(), self.starts.len());
            self.starts.push(Pending {
                recipient: recipient.clone(),
                current: event.id.clone(),
                start: event,
                released: 0,
                qualified: false,
                closed: false,
            });
            return;
        }
        // Old releases carry a part number. Ordinary sends appended by a
        // previous interrupted drain have only the stable client ID.
        let release = field("follow_up_of")
            .zip(event.data.get("part").and_then(Value::as_u64))
            .or_else(|| {
                let (id, part) = field("client_id")?
                    .strip_prefix("follow-up:")?
                    .rsplit_once(':')?;
                Some((id, part.parse().ok()?))
            });
        if let Some((id, part)) = release
            && let Some(&index) = self.by_part.get(id)
        {
            let pending = &mut self.starts[index];
            if pending.start.id == id
                && event.by == pending.start.by
                && part == pending.released as u64 + 2
            {
                pending.released += 1;
                pending.current.clone_from(&event.id);
                pending.qualified = false;
                self.by_part.insert(event.id, index);
            }
        } else if let Some(parent) = field("reply_to")
            && let Some(index) = self.by_part.get(parent)
        {
            self.starts[*index].reply(&event, parent);
        }
    }
}

pub(crate) fn migrate(home: &HomeLayout, id: &str) {
    // At most one attempt per process. Leave the marker absent on failure
    // so the next restart retries, without retrying on each send or tick.
    if let Err(error) = drain(home, id) {
        tracing::warn!(group_id = id, code = %error.code, "legacy message migration incomplete");
    }
}

fn text(part: &Value) -> Result<&str, OpError> {
    part.as_str()
        .or_else(|| part.get("text").and_then(Value::as_str))
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| OpError::new("invalid_message", "invalid stored message part"))
}

fn drain(home: &HomeLayout, id: &str) -> Result<(), OpError> {
    let store = GroupStore::new(home.clone()).map_err(OpError::io)?;
    let done = store
        .state_dir(id)
        .map_err(OpError::io)?
        .join("follow_ups.migrated");
    if done.try_exists().map_err(OpError::io)? {
        return Ok(());
    }
    let group = store.load(id).map_err(OpError::io)?;
    let path = store.ledger_path(id).map_err(OpError::io)?;
    let mut history = History::default();
    ledger::visit_validated_suffix(&path, "\"follow_ups\"", |event| {
        if event.group_id == id {
            history.note(event);
        }
    })
    .map_err(OpError::io)?;
    let mut sent = 0;
    let mut notices = 0;
    for item in history.starts.iter().filter(|item| !item.closed) {
        let mut next = item.released;
        // A qualifying threaded reply also proved delivery in the retired
        // projection. It allowed exactly one part, never the entire tail.
        if item.qualified
            && let Some(part) = item.parts().get(next)
        {
            release(home, &group, item, part)?;
            next += 1;
            sent += 1;
        }
        if next < item.parts().len() {
            notify(home, &group, item, next)?;
            notices += 1;
        }
    }
    let counts = json!({"released":sent, "notices":notices});
    cccc_core::fs::atomic_write(&done, counts.to_string().as_bytes()).map_err(OpError::io)?;
    cccc_runtime::diagnostic(format_args!("CCCC_MESSAGE_MIGRATION group={id} {counts}"));
    Ok(())
}

fn release(
    home: &HomeLayout,
    group: &GroupDoc,
    item: &Pending,
    part: &Value,
) -> Result<(), OpError> {
    let start = &item.start;
    let final_mode = start
        .data
        .get("follow_up_final_mode")
        .and_then(Value::as_str);
    let mode = if item.released + 1 == item.parts().len() {
        final_mode
            .filter(|mode| matches!(*mode, "request_reply" | "mail"))
            .unwrap_or("send")
    } else {
        "send"
    };
    let mut data = json!({
        "to":[item.recipient], "text":text(part)?, "message_mode":mode, "format":"plain",
        "client_id":format!("follow-up:{}:{}",start.id, item.released+2)
    })
    .as_object()
    .cloned()
    .expect("message");
    message_metadata::add_sender_snapshot(group, &start.by, &mut data);
    let event = super::append_in_scope(
        home,
        &group.group_id,
        "chat.message",
        &start.by,
        data,
        start.scope_key.clone(),
        false,
    )?;
    if mode == "mail" {
        crate::ops::automation_runtime::notify_idle_mail_recipients(home, group, &event);
    } else {
        let _ = actor_delivery::dispatch(home, group, &event);
    }
    Ok(())
}

fn notify(home: &HomeLayout, group: &GroupDoc, item: &Pending, next: usize) -> Result<(), OpError> {
    let start = &item.start;
    if start.by.is_empty() {
        return Err(OpError::new("invalid_message", "missing sequence sender"));
    }
    let remaining = &item.parts()[next..];
    let mut body = format!(
        "Sequence {} ended at part {}/{} when follow-ups was removed. {} parts not sent.",
        start.id,
        next + 1,
        item.parts().len() + 1,
        remaining.len()
    );
    for (offset, part) in remaining.iter().enumerate() {
        use std::fmt::Write;
        write!(body, "\n{}. {}", next + offset + 2, text(part)?).expect("write string");
    }
    let data = json!({
        "kind":"info","title":"Message sequence ended","target_actor_id":start.by,
        "im_visibility":"internal","text":body,"related_event_id":start.id,
        "client_id":format!("follow-ups-removed:{}",start.id)
    })
    .as_object()
    .cloned()
    .expect("notice");
    let event = super::append_in_scope(
        home,
        &group.group_id,
        "system.notify",
        "system",
        data,
        start.scope_key.clone(),
        false,
    )?;
    let _ = actor_delivery::dispatch(home, group, &event);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_writer_releases_only_due_parts_and_notifies_senders_once() {
        use crate::dispatch_concurrency::DispatchLocks;
        use cccc_contracts::{Actor, GroupState};
        use serde_json::json;

        let temp = tempfile::tempdir().expect("fixture");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let store = GroupStore::new(home.clone()).expect("store");
        let mut group = store.create("migration", "").expect("group");
        cccc_core::actors::add(&mut group, Actor::new("peer")).expect("actor");
        group.state = GroupState::Stopped;
        store.save(&group).expect("save");
        let id = &group.group_id;
        let path = store.ledger_path(id).expect("path");
        let append = |kind: &str, by: &str, data: serde_json::Value| {
            let mut event = Event::new(kind, id);
            event.by = by.into();
            event.scope_key = "original".into();
            event.data = data.as_object().cloned().expect("data");
            ledger::append(&path, &event).expect("append");
            event.id
        };
        let start = |parts| {
            append(
                "chat.message",
                "user",
                json!({
                    "text":"first", "to":["peer"],"message_mode":"send","follow_ups":parts
                }),
            )
        };
        let open = start(json!([{"text":"second"},{"text":"third","only_if":"later"}]));
        append(
            "chat.message",
            "peer",
            json!({"reply_to":open, "text":"approved"}),
        );
        let paused = start(json!([{"text":"private", "only_if":"go"}, "unsent"]));
        append(
            "chat.message",
            "peer",
            json!({"reply_to":paused, "text":"wait"}),
        );
        let partial = start(json!(["old", "already appended", "remaining"]));
        append(
            "chat.message",
            "user",
            json!({"text":"old","to":["peer"],"follow_up_of":partial,"part":2}),
        );
        append(
            "chat.message",
            "user",
            json!({"text":"already appended","to":["peer"],
            "client_id":format!("follow-up:{partial}:3"),"message_mode":"send"}),
        );
        let complete = start(json!(["already delivered"]));
        append(
            "chat.message",
            "user",
            json!({"text":"already delivered","follow_up_of":complete,"part":2}),
        );
        let cancelled = start(json!(["cancelled"]));
        append(
            "chat.reply_request.cancelled",
            "user",
            json!({"source_event_id":cancelled}),
        );
        let stopped = start(json!([{"text":"stopped","stop_if":"stop"}]));
        append(
            "chat.message",
            "peer",
            json!({"reply_to":stopped,"text":"STOP"}),
        );
        let before = ledger::read_all(&path).expect("before").len();

        let marker = store
            .state_dir(id)
            .expect("state")
            .join("follow_ups.migrated");
        let locks = DispatchLocks::for_home(&home).expect("locks");
        assert!(!marker.exists());
        locks.with_group_write_blocking(id, || assert!(marker.is_file()));
        let events = ledger::read_all(&path).expect("history");
        let sent = &events[before..];
        assert_eq!(sent.len(), 4);
        let release = &sent[0];
        assert_eq!(release.data["client_id"], format!("follow-up:{open}:2"));
        assert_eq!(release.kind, "chat.message");
        assert_eq!(release.scope_key, "original");
        assert_eq!(release.by, "user");
        assert_eq!(release.data["to"], json!(["peer"]));
        assert_eq!(release.data["text"], "second");
        for (notice, (seq, unsent)) in sent[1..].iter().zip([
            (&open, "third"),
            (&paused, "private"),
            (&partial, "remaining"),
        ]) {
            assert_eq!(notice.kind, "system.notify");
            assert_eq!(notice.data["target_actor_id"], "user");
            assert_eq!(
                notice.data["client_id"],
                format!("follow-ups-removed:{seq}")
            );
            assert!(notice.data["text"].as_str().expect("text").contains(unsent));
        }
        assert!(
            sent[2].data["text"]
                .as_str()
                .expect("text")
                .contains("unsent")
        );
        // The partial sequence simulated interruption after a release. Now
        // simulate exit after the final notice but before marking completion.
        std::fs::remove_file(&marker).expect("interrupt");
        locks.with_group_write_blocking(id, || assert!(!marker.exists()));
        let restarted = DispatchLocks::for_home(&home).expect("restart");
        restarted.with_group_write_blocking(id, || assert!(marker.is_file()));
        assert_eq!(ledger::read_all(&path).expect("history"), events);
    }

    #[tokio::test]
    async fn ordinary_writers_migrate_only_their_own_group_before_returning() {
        use crate::dispatch_concurrency::DispatchLocks;
        let temp = tempfile::tempdir().expect("fixture");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let store = GroupStore::new(home.clone()).expect("store");
        let first = store.create("one", "").expect("group").group_id;
        let other = store.create("two", "").expect("group").group_id;
        let marker = |id: &str| {
            store
                .state_dir(id)
                .expect("state")
                .join("follow_ups.migrated")
        };
        let locks = DispatchLocks::for_home(&home).expect("locks");
        let request = cccc_contracts::DaemonRequest {
            v: 1,
            op: "send".into(),
            args: json!({"group_id":first})
                .as_object()
                .cloned()
                .expect("args"),
        };
        let _permit = locks.acquire_for(&home, &request).await;
        assert!(marker(&first).is_file());
        assert!(!marker(&other).exists());
        let _maintenance = locks.group_write(&other).await;
        assert!(marker(&other).is_file());
    }
}
