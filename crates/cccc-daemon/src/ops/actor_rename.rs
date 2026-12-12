use super::*;
use cccc_core::{context::ContextStore, inbox};
use std::io;
use std::path::PathBuf;

pub(super) fn run(home: &HomeLayout, request: &DaemonRequest) -> OpResult {
    if request.args.get("by").and_then(Value::as_str) != Some("user")
        || request.args.contains_key("_cccc_web_binding")
        || crate::ops::profile_access::require_admin_user(request).is_err()
    {
        return Err(OpError::new(
            "permission_denied",
            "Only the user can rename an Actor",
        ));
    }
    let old = required_arg(request, "actor_id")?;
    let new = actors::validate_actor_id(&required_arg(request, "new_actor_id")?)
        .map_err(OpError::invalid)?;
    let group = load(home, request)?;
    authorize(&group, request, ActorAction::Update, &old)?;
    let id = &group.group_id;
    let actor = actors::find(&group, &old)
        .ok_or_else(|| OpError::new("actor_not_found", "Actor not found"))?;
    if actor.internal_kind.is_some() || new == "voice-secretary" {
        return Err(OpError::invalid(
            "A service cannot be renamed or used as an Actor ID",
        ));
    }
    if actors::find(&group, &new).is_some() {
        return Err(OpError::new(
            "actor_exists",
            "Destination Actor already exists",
        ));
    }
    crate::ops::actor_switch::refuse_pending(home, id, &old)?;
    let _fence = actor_delivery::fence_actor(id, &old);
    let _browser = actor_runtime::hold_browser_work(home, id, &old)?;
    if observe_actor_process_running(home, &group, actor)? {
        return Err(OpError::new(
            "actor_running",
            "Stop the Actor before renaming it",
        ));
    }

    let mut files: Vec<_> = runtime_session::receipt_paths(home, id, &old)
        .map_err(OpError::io)?
        .into_iter()
        .zip(runtime_session::receipt_paths(home, id, &new).map_err(OpError::io)?)
        .collect();
    files.push(actor_secrets::rename_paths(home, id, &old, &new)?);
    let store = store(home)?;
    let ledger = store.ledger_path(id).map_err(OpError::io)?;
    let contexts = ContextStore::new(home.clone()).map_err(OpError::io)?;
    let mut event = Event::new("actor.rename", id);
    event.by = "user".into();
    let renamed = store.mutate_with_rollback(id, |doc| {
        if actors::find(doc, &old) != Some(actor) || actors::find(doc, &new).is_some() {
            return Err(io::Error::other("Actor membership changed during rename"));
        }
        for key in [RUNTIME_STATES_KEY, actors::WEB_MODEL_BROWSER_TARGETS_KEY] {
            if let Some(states) = doc.extra.get_mut(key).and_then(Value::as_object_mut) {
                if states.contains_key(&new) {
                    return Err(io::Error::other("Destination already has runtime state"));
                }
                if let Some(state) = states.remove(&old) {
                    states.insert(new.clone(), state);
                }
            }
        }
        // Keep the generation, role order, launch settings and enabled flag.
        let member = doc.actors.iter_mut().find(|item| item.id == old).expect("checked actor");
        member.id.clone_from(&new);
        member.updated_at = cccc_contracts::utc_now();
        Ok(member.clone())
    }, |_| {
        contexts.rename_actor_with_rollback(id, &old, &new, |tasks| {
            inbox::rename_cursor_with_rollback(home, id, &old, &new, |cursor| {
                event.data = json!({"actor_id":old,"new_actor_id":new,"generation":actors::generation_identity(actor),
                    "task_ids":tasks,"cursor_event_id":cursor}).as_object().expect("rename data").clone();
                move_files(&files, &old, &new, || ledger::append(&ledger, &event))
            })
        })
    }).map_err(OpError::io)?;
    object(json!({"actor":renamed,"event":event}))
}

// The dispatch write permit excludes concurrent launches and private env
// changes. Never put receipt contents or private environment values in events.
fn move_files(
    files: &[(PathBuf, PathBuf)],
    old: &str,
    new: &str,
    commit: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    for (_, target) in files {
        if target.try_exists()? {
            return Err(io::Error::other("Destination already has saved Actor data"));
        }
    }
    let (source, target) = &files[0];
    let receipt = if source.try_exists()? {
        Some(cccc_core::fs::read_json::<serde_json::Map<String, Value>>(
            source,
        )?)
    } else {
        None
    };
    let mut moved = Vec::new();
    let result = (|| {
        for (from, to) in files {
            if from.try_exists()? {
                std::fs::rename(from, to)?;
                moved.push((from, to));
            }
        }
        if let Some(mut updated) = receipt.clone() {
            if updated.get("actor_id").is_some_and(|id| id != old) {
                return Err(io::Error::other("Saved Actor identity does not match"));
            }
            updated.insert("actor_id".into(), json!(new));
            cccc_core::fs::write_json_committed(target, &updated)?;
        }
        commit()
    })();
    if let Err(error) = result {
        let mut failures = Vec::new();
        for (from, to) in moved.into_iter().rev() {
            if let Err(rollback) = std::fs::rename(to, from) {
                failures.push(rollback.to_string());
            }
        }
        if let Some(original) = receipt
            && let Err(rollback) = cccc_core::fs::write_json_committed(source, &original)
        {
            failures.push(rollback.to_string());
        }
        if !failures.is_empty() {
            return Err(io::Error::other(format!(
                "{error}; rollback failed: {}",
                failures.join(", ")
            )));
        }
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cccc_contracts::DaemonResponse;

    struct Fixture {
        temp: tempfile::TempDir,
        home: HomeLayout,
        group: GroupDoc,
    }

    impl Fixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("tempdir");
            let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
            let store = GroupStore::new(home.clone()).expect("store");
            let mut group = store.create("rename", "").expect("group");
            let mut actor = Actor::new("first");
            actor.title = "Original title".into();
            actor.command = vec!["codex".into(), "app-server".into()];
            actor.model_label = "selected model".into();
            actor.env.insert("LANG".into(), "C".into());
            actors::add(&mut group, actor).expect("add");
            actors::add(&mut group, Actor::new("other")).expect("other");
            store.save(&group).expect("save");
            let fixture = Self { temp, home, group };
            fixture.append("actor.add", json!({"actor":fixture.group.actors[0]}));
            fixture
        }

        fn append(&self, kind: &str, data: Value) -> Event {
            let mut event = Event::new(kind, &self.group.group_id);
            event.by = "user".into();
            event.data = data.as_object().expect("object").clone();
            ledger::append(&self.path(), &event).expect("append");
            event
        }

        fn path(&self) -> PathBuf {
            GroupStore::new(self.home.clone())
                .expect("store")
                .ledger_path(&self.group.group_id)
                .expect("path")
        }

        fn load(&self) -> GroupDoc {
            GroupStore::new(self.home.clone())
                .expect("store")
                .load(&self.group.group_id)
                .expect("load")
        }

        fn rename(&self, old: &str, new: &str, by: &str) -> DaemonResponse {
            crate::handle_request(&self.home, &DaemonRequest {
                v:1, op:"actor_rename".into(),
                args:json!({"by":by,"group_id":self.group.group_id,"actor_id":old,"new_actor_id":new})
                    .as_object().expect("args").clone()
            })
        }

        fn record(&self) {
            let actor = &self.group.actors[0];
            runtime_session::record_codex_app_thread(
                &self.home,
                &self.group.group_id,
                "first",
                self.temp.path(),
                &actor.command,
                &actor.env,
                runtime_session::CodexAppThread {
                    id: "thread-1",
                    resumed: false,
                },
            )
            .expect("receipt");
        }
    }

    #[test]
    fn rename_preserves_actor_and_resumes_the_recorded_thread() {
        let f = Fixture::new();
        let id = &f.group.group_id;
        f.record();
        let response = f.rename("first", "second", "user");
        assert!(response.ok, "{:?}", response.error);
        let mut expected = f.group.actors[0].clone();
        let actor = &f.load().actors[0];
        expected.id = "second".into();
        expected.updated_at.clone_from(&actor.updated_at);
        assert_eq!(&expected, actor);
        assert!(
            runtime_session::snapshot(&f.home, id, "first")
                .expect("old")
                .is_none()
        );
        let receipt = runtime_session::snapshot(&f.home, id, "second")
            .expect("read")
            .expect("new");
        assert_eq!(receipt["actor_id"], "second");
        let attempt = runtime_session::prepare_codex_app_thread(
            &f.home,
            id,
            "second",
            f.temp.path(),
            &actor.command,
            &actor.env,
        )
        .expect("prepare")
        .expect("resume");
        assert_eq!(attempt.session_id, "thread-1");
    }

    #[test]
    fn rename_moves_task_ownership_and_unread_mail_across_repeated_renames() {
        let f = Fixture::new();
        let id = &f.group.group_id;
        let contexts = ContextStore::new(f.home.clone()).expect("contexts");
        let op = json!({"op":"task.create","title":"assignment","assignee":"first","handoff_to":"first"});
        contexts
            .sync(
                id,
                &[op.as_object().expect("task").clone()],
                None,
                "first",
                false,
            )
            .expect("create");
        let mail = || {
            f.append(
                "chat.message",
                json!({"message_mode":"mail","to":["first"],"text":"mail"}),
            )
        };
        let read = mail();
        inbox::consume_unread(&f.home, &f.group, "first", "first", 1).expect("consume");
        let cursor = inbox::cursor_details(&f.home, id, "first").expect("cursor");
        assert_eq!(cursor.0, read.id);
        let pending = mail();
        let renamed = f.rename("first", "second", "user");
        assert!(renamed.ok, "{:?}", renamed.error);
        assert_eq!(renamed.result["event"]["kind"], "actor.rename");
        assert_eq!(renamed.result["event"]["data"]["cursor_event_id"], read.id);
        let task = &contexts.load(id).expect("load tasks").tasks[0];
        assert_eq!(task["assignee"], "second");
        assert_eq!(task["handoff_to"], "second");
        assert_eq!(task["created_by"], "first");
        assert_eq!(task["rev"], 2);
        assert_eq!(
            renamed.result["event"]["data"]["task_ids"],
            json!([task["id"]])
        );
        assert!(inbox::cursor(&f.home, id, "first").expect("old").is_none());
        assert_eq!(
            inbox::cursor_details(&f.home, id, "second").expect("moved"),
            cursor
        );
        assert_eq!(
            inbox::list_unread(&f.home, &f.load(), "second", 10).expect("unread"),
            vec![pending.clone()]
        );
        assert!(f.rename("second", "third", "user").ok);
        // Reusing the first ID must not redirect its new mail to the third.
        let mut group = f.load();
        actors::add(&mut group, Actor::new("first")).expect("reuse");
        GroupStore::new(f.home.clone())
            .expect("store")
            .save(&group)
            .expect("save");
        f.append("actor.add", json!({"actor":{"id":"first"}}));
        let fresh = mail();
        assert_eq!(
            inbox::list_unread(&f.home, &group, "first", 10).expect("new actor"),
            vec![fresh]
        );
        assert_eq!(
            inbox::consume_unread(&f.home, &group, "third", "third", 10)
                .expect("read")
                .messages,
            vec![pending]
        );
        assert!(
            inbox::list_unread(&f.home, &group, "third", 10)
                .expect("empty")
                .is_empty()
        );
    }

    #[test]
    fn rename_without_cursor_never_inherits_retired_destination_mail() {
        let f = Fixture::new();
        f.append(
            "chat.message",
            json!({"message_mode":"mail","to":["second"],"text":"previous member"}),
        );
        let wanted = f.append(
            "chat.message",
            json!({"message_mode":"mail","to":["first"],"text":"pending"}),
        );
        assert!(f.rename("first", "second", "user").ok);
        assert_eq!(
            inbox::list_unread(&f.home, &f.load(), "second", 10).expect("pending"),
            vec![wanted]
        );
        assert!(
            inbox::list_unread(&f.home, &f.load(), "other", 10)
                .expect("unrelated")
                .is_empty()
        );
    }

    #[test]
    fn rename_preserves_unread_mail_from_before_and_during_a_retired_membership() {
        let f = Fixture::new();
        let before = f.append(
            "chat.message",
            json!({"message_mode":"mail","to":["first"],"text":"before"}),
        );
        f.append("actor.add", json!({"actor":{"id":"second"}}));
        let mut during = Event::new("chat.message", &f.group.group_id);
        during.by = "second".into();
        during.data = json!({"message_mode":"mail","to":["first"],"text":"during"})
            .as_object()
            .expect("message")
            .clone();
        ledger::append(&f.path(), &during).expect("mail");
        f.append("actor.remove", json!({"actor_id":"second"}));
        assert!(f.rename("first", "second", "user").ok);
        assert_eq!(
            inbox::consume_unread(&f.home, &f.load(), "second", "second", 10)
                .expect("read")
                .messages,
            vec![before, during]
        );
    }

    #[test]
    fn rename_moves_private_environment_without_recording_its_contents() {
        let f = Fixture::new();
        let id = &f.group.group_id;
        let values = BTreeMap::from([("EXAMPLE_SETTING".to_owned(), "fixture-only".to_owned())]);
        actor_secrets::replace(&f.home, id, "first", values.clone()).expect("store");
        let response = f.rename("first", "second", "user");
        assert!(response.ok, "{:?}", response.error);
        let encoded = serde_json::to_string(&response.result).expect("encode response");
        assert!(!encoded.contains("fixture-only"));
        assert!(
            actor_secrets::values(&f.home, id, "first")
                .expect("old")
                .is_empty()
        );
        assert_eq!(
            actor_secrets::values(&f.home, id, "second").expect("new"),
            values
        );
    }

    #[test]
    fn rename_refuses_actor_callers_and_occupied_or_reserved_ids() {
        let f = Fixture::new();
        for (new, by, code) in [
            ("second", "first", "permission_denied"),
            ("other", "user", "actor_exists"),
            ("system", "user", "invalid_args"),
        ] {
            assert_eq!(
                f.rename("first", new, by).error.expect("refused").code,
                code
            );
        }
        assert_eq!(f.load().actors, f.group.actors);
    }

    #[cfg(unix)]
    #[test]
    fn rename_refuses_a_running_actor_without_stopping_it() {
        let f = Fixture::new();
        let id = &f.group.group_id;
        cccc_runtime::start(cccc_runtime::LaunchSpec {
            group_id: id.clone(),
            actor_id: "first".into(),
            runner: cccc_contracts::RunnerKind::Pty,
            command: vec!["/bin/sleep".into(), "30".into()],
            cwd: f.temp.path().into(),
            env: BTreeMap::new(),
            cols: 80,
            rows: 24,
        })
        .expect("start");
        let result = f.rename("first", "second", "user");
        let running = cccc_runtime::status(id, "first").expect("status").running;
        cccc_runtime::stop(id, "first").expect("stop fixture");
        assert!(running);
        assert_eq!(result.error.expect("refused").code, "actor_running");
        assert_eq!(f.load().actors, f.group.actors);
    }

    #[test]
    fn rename_restores_the_original_actor_and_receipt_if_the_ledger_fails() {
        let f = Fixture::new();
        f.record();
        let id = &f.group.group_id;
        let contexts = ContextStore::new(f.home.clone()).expect("contexts");
        let task = json!({"op":"task.create","title":"assignment","assignee":"first"});
        contexts
            .sync(
                id,
                &[task.as_object().expect("task").clone()],
                None,
                "user",
                false,
            )
            .expect("create");
        let before = contexts.load(id).expect("before");
        f.append(
            "chat.message",
            json!({"message_mode":"mail","to":["first"],"text":"read"}),
        );
        inbox::consume_unread(&f.home, &f.group, "first", "first", 1).expect("consume");
        let cursor = inbox::cursor_details(&f.home, id, "first").expect("cursor");
        let receipt = runtime_session::snapshot(&f.home, id, "first").expect("receipt");
        let ledger = f.path();
        std::fs::rename(&ledger, ledger.with_extension("backup")).expect("move ledger");
        std::fs::create_dir(&ledger).expect("prevent append");
        assert!(!f.rename("first", "second", "user").ok);
        assert_eq!(f.load().actors, f.group.actors);
        assert_eq!(contexts.load(id).expect("restored").tasks, before.tasks);
        assert_eq!(
            inbox::cursor_details(&f.home, id, "first").expect("original cursor"),
            cursor
        );
        assert!(
            inbox::cursor(&f.home, id, "second")
                .expect("no cursor")
                .is_none()
        );
        assert_eq!(
            runtime_session::snapshot(&f.home, id, "first").expect("original"),
            receipt
        );
        assert!(
            runtime_session::snapshot(&f.home, id, "second")
                .expect("target")
                .is_none()
        );
    }
}
