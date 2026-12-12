//! One-time retirement of multipart messages. Called only by startup restore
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

pub(in crate::ops) fn drain(
    home: &HomeLayout,
    store: &GroupStore,
    group: &GroupDoc,
) -> Result<(), OpError> {
    let id = &group.group_id;
    let done = store
        .state_dir(id)
        .map_err(OpError::io)?
        .join("legacy-parts-v1.done");
    if done.try_exists().map_err(OpError::io)? {
        return Ok(());
    }
    let path = store.ledger_path(id).map_err(OpError::io)?;
    let mut history = History::default();
    ledger::visit_validated_snapshot(&path, |event| {
        if event.group_id == *id {
            history.note(event);
        }
    })
    .map_err(OpError::io)?;
    for item in history.starts.iter().filter(|item| !item.closed) {
        for (index, part) in item.parts().iter().enumerate().skip(item.released) {
            let text = part
                .as_str()
                .or_else(|| part.get("text").and_then(Value::as_str))
                .filter(|text| !text.trim().is_empty())
                .ok_or_else(|| OpError::new("invalid_message", "invalid stored message part"))?;
            let mut data = json!({
                "to":[item.recipient], "text":text, "message_mode":"send", "format":"plain",
                "client_id":format!("follow-up:{}:{}",item.start.id, index+2)
            })
            .as_object()
            .cloned()
            .expect("message");
            message_metadata::add_sender_snapshot(group, &item.start.by, &mut data);
            let event = super::append_in_scope(
                home,
                id,
                "chat.message",
                &item.start.by,
                data,
                item.start.scope_key.clone(),
                false,
            )?;
            let _ = actor_delivery::dispatch(home, group, &event);
        }
    }
    cccc_core::fs::atomic_write(&done, b"done\n").map_err(OpError::io)
}
