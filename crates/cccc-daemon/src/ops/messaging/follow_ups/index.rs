//! A marker is written before part one, so a crash can leave a harmless
//! false positive but cannot hide a committed sequence. Only the ledger
//! determines what is due. No message content is copied to the marker.

use cccc_contracts::Event;
use cccc_core::follow_ups::{FollowUps, Release, Stall};
use cccc_core::ledger::{SnapshotCursor, SnapshotUpdate};
use cccc_core::{GroupDoc, HomeLayout};
use chrono::Utc;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

const ACTIVE: &str = "follow_ups.active";
const CHECKED: &str = "follow_ups.checked";

fn dir(home: &HomeLayout, id: &str) -> PathBuf {
    home.groups_dir().join(id)
}

fn mark(path: &Path) -> io::Result<()> {
    cccc_core::fs::atomic_write(path, b"1\n")
}

pub(crate) fn register(home: &HomeLayout, id: &str) -> io::Result<()> {
    let path = dir(home, id);
    let marker = path.join("state").join(ACTIVE);
    if marker.try_exists()? {
        return Ok(());
    }
    // A checked idle Group has no unfinished sequence before this append.
    // Seed at EOF so starting one does not decode history under the writer.
    if path.join("state").join(CHECKED).try_exists()? {
        let slot = entry(&path);
        let mut index = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *index = Index {
            cursor: SnapshotCursor::at_end(&path.join("ledger.jsonl"))?,
            ..Index::default()
        };
    }
    mark(&marker)
}

// One migration for pre-marker Groups. Called by background restore
// outside dispatch permits. A concurrent new start sets ACTIVE separately.
pub(crate) fn discover(home: &HomeLayout, id: &str) -> io::Result<()> {
    let path = dir(home, id);
    let checked = path.join("state").join(CHECKED);
    if checked.try_exists()? {
        return Ok(());
    }
    let pending = with_index(&path, |index| !index.starts.is_empty())?;
    if pending {
        mark(&path.join("state").join(ACTIVE))?;
    }
    mark(&checked)
}

#[derive(Default)]
struct Index {
    cursor: SnapshotCursor,
    active: Active,
}

#[derive(Default)]
struct Active {
    sequences: FollowUps,
    // Scope and total come from the original part, including after rotation.
    starts: HashMap<String, (String, usize)>,
    notified: HashSet<String>,
    releases: HashSet<(String, String)>,
}

impl Active {
    fn note(&mut self, event: &Event) {
        self.sequences.note(event);
        if event.kind == "chat.message" {
            if let Some(later) = event.data.get("follow_ups").and_then(Value::as_array) {
                self.starts
                    .insert(event.id.clone(), (event.scope_key.clone(), later.len() + 1));
            }
            if let Some(key) = event.data.get("client_id").and_then(Value::as_str)
                && key.starts_with("follow-up:")
            {
                self.releases.insert((event.by.clone(), key.to_owned()));
            }
        } else if event.kind == "system.notify"
            && let Some(key) = event.data.get("follow_up_stall").and_then(Value::as_str)
        {
            self.notified.insert(key.to_owned());
        }
    }

    fn prune(&mut self) {
        self.sequences.retain_open();
        self.starts.retain(|id, _| self.sequences.is_open(id));
        self.notified.retain(|key| {
            key.rsplit_once(':')
                .is_some_and(|(id, _)| self.starts.contains_key(id))
        });
        self.releases.retain(|(_, key)| {
            key.strip_prefix("follow-up:")
                .and_then(|key| key.rsplit_once(':'))
                .is_some_and(|(id, _)| self.starts.contains_key(id))
        });
    }
}

type Entry = Arc<Mutex<Index>>;
type Cache = VecDeque<(PathBuf, Entry)>;

fn entry(path: &Path) -> Entry {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    let mut cache = CACHE
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = cache
        .iter()
        .position(|(key, _)| key == path)
        .and_then(|pos| cache.remove(pos))
        .map(|(_, entry)| entry)
        .unwrap_or_default();
    cache.push_back((path.to_owned(), entry.clone()));
    if cache.len() > 32 {
        cache.pop_front();
    }
    entry
}

fn refresh<T>(path: &Path, inspect: impl FnOnce(&Index) -> T) -> io::Result<T> {
    let entry = entry(path);
    let mut index = entry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Index { cursor, active } = &mut *index;
    cursor.visit(&path.join("ledger.jsonl"), |update| match update {
        SnapshotUpdate::Reset => *active = Active::default(),
        SnapshotUpdate::Event(event) => active.note(&event),
    })?;
    active.prune();
    Ok(inspect(&index))
}

fn with_index<T>(path: &Path, inspect: impl FnOnce(&Active) -> T) -> io::Result<T> {
    refresh(path, |index| inspect(&index.active))
}

pub(super) fn sender(
    home: &HomeLayout,
    id: &str,
    parent: &str,
    by: &str,
    text: &str,
) -> io::Result<Option<String>> {
    let path = dir(home, id);
    if !path.join("state").join(ACTIVE).try_exists()?
        && path.join("state").join(CHECKED).try_exists()?
    {
        return Ok(None);
    }
    with_index(&path, |index| {
        index
            .sequences
            .intermediate_sender(parent, by, text)
            .map(str::to_owned)
    })
}

pub(crate) struct Due {
    cursor: SnapshotCursor,
    releases: Vec<(Release, String)>,
    stalls: Vec<(Stall, usize)>,
    idle: bool,
}

// A negative marker check is the entire steady-state cost for an idle Group.
pub(crate) fn prepare(home: &HomeLayout, id: &str) -> io::Result<Option<Due>> {
    let path = dir(home, id);
    if !path.join("state").join(ACTIVE).try_exists()? {
        return Ok(None);
    }
    refresh(&path, |index| {
        let active = &index.active;
        let releases: Vec<_> = active
            .sequences
            .answered()
            .into_iter()
            .filter_map(|release| {
                let key = format!("follow-up:{}:{}", release.sequence_id, release.part);
                if active.releases.contains(&(release.by.clone(), key)) {
                    return None;
                }
                let (scope, _) = active.starts.get(&release.sequence_id)?;
                Some((release, scope.clone()))
            })
            .collect();
        let stalls: Vec<_> = active
            .sequences
            .stalled(Utc::now())
            .into_iter()
            .filter_map(|stall| {
                let key = format!("{}:{}", stall.sequence_id, stall.waiting_on_part);
                if active.notified.contains(&key) {
                    return None;
                }
                let (_, total) = active.starts.get(&stall.sequence_id)?;
                Some((stall, *total))
            })
            .collect();
        let idle = active.starts.is_empty();
        (idle || !releases.is_empty() || !stalls.is_empty()).then(|| Due {
            cursor: index.cursor.clone(),
            releases,
            stalls,
            idle,
        })
    })
}

impl Due {
    // The existing Group writer serializes this commit with sends, replies,
    // cancellations and rotation. A changed snapshot retries next pass.
    pub(crate) fn apply(self, home: &HomeLayout, group: &GroupDoc, notify: bool) -> io::Result<()> {
        let path = dir(home, &group.group_id);
        if !self.cursor.is_current(&path.join("ledger.jsonl"))? {
            return Ok(());
        }
        if self.idle {
            let marker = path.join("state").join(ACTIVE);
            if marker.try_exists()? {
                std::fs::remove_file(marker)?;
            }
            return Ok(());
        }
        for (release, scope) in self.releases {
            if let Err(error) = super::append_release(home, group, &release, scope) {
                tracing::warn!(message=%error.message, "follow-up release failed");
            }
        }
        if notify {
            for (stall, total) in self.stalls {
                super::wake_stalled(home, group, &stall, total);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cccc_core::{GroupStore, ledger};
    use serde_json::json;

    fn fixture() -> (tempfile::TempDir, HomeLayout, GroupDoc, PathBuf) {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let store = GroupStore::new(home.clone()).expect("store");
        let group = store.create("sequences", "").expect("group");
        let path = store.ledger_path(&group.group_id).expect("path");
        (temp, home, group, path)
    }

    fn append(path: &Path, id: &str, by: &str, data: Value) -> Event {
        let mut event = Event::new("chat.message", id);
        event.by = by.into();
        event.data = data.as_object().expect("object").clone();
        ledger::append(path, &event).expect("append");
        event
    }

    fn start(path: &Path, id: &str) -> Event {
        append(
            path,
            id,
            "alice",
            json!({"to":["bob"],"text":"first",
            "message_mode":"send","follow_up_final_mode":"mail","follow_ups":[{"text":"last"}]}),
        )
    }

    #[test]
    fn idle_tick_does_not_open_the_ledger() {
        let (_temp, home, group, path) = fixture();
        let id = &group.group_id;
        append(&path, id, "alice", json!({"to":["bob"],"text":"ordinary"}));
        discover(&home, id).expect("upgrade");
        std::fs::rename(&path, path.with_extension("saved")).expect("move aside");
        std::fs::create_dir(&path).expect("any ledger read would fail");
        assert!(prepare(&home, id).expect("idle").is_none());
        discover(&home, id).expect("restart does not rediscover");
    }

    #[test]
    fn upgrade_recovers_a_reply_and_restart_does_not_release_twice() {
        let (_temp, home, group, path) = fixture();
        let id = &group.group_id;
        let first = start(&path, id);
        append(&path, id, "bob", json!({"reply_to":first.id,"text":"yes"}));
        // No marker on upgrade. Simulate a process exit after the reply.
        discover(&home, id).expect("upgrade");
        let forget =
            || *entry(path.parent().expect("dir")).lock().expect("cache") = Index::default();
        forget();
        let due = prepare(&home, id).expect("snapshot").expect("due");
        due.apply(&home, &group, true).expect("release");
        forget();
        let cleanup = prepare(&home, id).expect("snapshot").expect("completed");
        cleanup.apply(&home, &group, true).expect("clear marker");
        assert!(prepare(&home, id).expect("idle").is_none());
        let parts = ledger::read_all(&path)
            .expect("history")
            .into_iter()
            .filter(|event| event.data.get("follow_up_of") == Some(&json!(first.id)))
            .collect::<Vec<_>>();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].data["part"], 2);
        assert_eq!(parts[0].data["text"], "last");
    }

    #[test]
    fn cancellation_between_preparation_and_commit_prevents_release() {
        let (_temp, home, group, path) = fixture();
        let id = &group.group_id;
        register(&home, id).expect("marker");
        let first = start(&path, id);
        assert!(prepare(&home, id).expect("no reply").is_none());
        append(&path, id, "bob", json!({"reply_to":first.id,"text":"yes"}));
        let due = prepare(&home, id).expect("prepared").expect("due");
        let mut cancel = Event::new("chat.reply_request.cancelled", id);
        cancel
            .data
            .insert("source_event_id".into(), json!(first.id));
        ledger::append(&path, &cancel).expect("cancel");
        due.apply(&home, &group, true)
            .expect("discard stale decision");
        prepare(&home, id)
            .expect("refresh")
            .expect("cleanup")
            .apply(&home, &group, true)
            .expect("settle");
        assert!(
            ledger::read_all(&path)
                .expect("events")
                .iter()
                .all(|e| !e.data.contains_key("follow_up_of"))
        );
    }
}
