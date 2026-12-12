use super::*;
use cccc_core::fs::{read_json, write_json, write_json_committed};
use cccc_core::{context::ContextStore, inbox};
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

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
    let old =
        actors::validate_actor_id(&required_arg(request, "actor_id")?).map_err(OpError::invalid)?;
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

    let (renamed, event) = apply(home, id, Some((actor, &new)))
        .map_err(|error| {
            let mut error = OpError::io(error);
            if pending_path(home, id).exists() {
                error.message.push_str(
                    ". The rename will resume on the next group operation that changes the group or its actors. Reads and stops remain available.",
                );
            }
            error
        })?
        .ok_or_else(|| OpError::io(io::Error::other("Missing rename intent")))?;
    object(json!({"actor":renamed,"event":event}))
}

const PENDING: &str = "actor_rename.pending.json";

fn pending_path(home: &HomeLayout, id: &str) -> PathBuf {
    home.groups_dir().join(id).join("state").join(PENDING)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Intent {
    old: String,
    new: String,
    generation: String,
    group_generation: String,
    id: String,
    ts: String,
    steps: Steps,
}

// Persist the original work list, not a progress counter. Each store can
// tell whether its own write landed, even if the process died mid-step.
#[derive(serde::Serialize, serde::Deserialize)]
struct Steps {
    task_ids: Vec<String>,
    cursor_event_id: Option<String>,
    files: Vec<String>,
}

type Files = BTreeMap<String, (PathBuf, PathBuf)>;

fn files(home: &HomeLayout, id: &str, old: &str, new: &str) -> io::Result<Files> {
    let mut files = Files::new();
    for (from, to) in runtime_session::receipt_paths(home, id, old)?
        .into_iter()
        .zip(runtime_session::receipt_paths(home, id, new)?)
    {
        let surface = from
            .parent()
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("Missing receipt directory"))?;
        files.insert(surface.to_owned(), (from, to));
    }
    let private = actor_secrets::rename_paths(home, id, old, new)
        .map_err(|error| io::Error::other(error.message))?;
    files.insert("environment".into(), private);
    Ok(files)
}

impl Intent {
    fn prepare(
        home: &HomeLayout,
        group: &GroupDoc,
        actor: &Actor,
        new: &str,
        files: &Files,
    ) -> io::Result<Self> {
        let id = &group.group_id;
        let old = &actor.id;
        let mut moves = Vec::new();
        for (name, (from, to)) in files {
            if to.try_exists()? {
                return Err(io::Error::other("Destination already has saved Actor data"));
            }
            if from.try_exists()? {
                if name == "runtime_sessions" {
                    let receipt: Value = read_json(from)?;
                    if receipt["actor_id"] != *old {
                        return Err(io::Error::other("Saved Actor identity does not match"));
                    }
                }
                moves.push(name.clone());
            }
        }
        let cursors = inbox::cursors(home, id)?;
        if cursors.contains_key(new) {
            return Err(io::Error::other("Destination already has a mail cursor"));
        }
        let event = Event::new("actor.rename", id);
        Ok(Self {
            old: old.clone(),
            new: new.to_owned(),
            generation: actors::generation_identity(actor),
            group_generation: group.generation.clone(),
            id: event.id,
            ts: event.ts,
            steps: Steps {
                task_ids: ContextStore::new(home.clone())?.actor_rename_tasks(id, old, new)?,
                cursor_event_id: cursors.get(old).cloned(),
                files: moves,
            },
        })
    }

    fn rename_member(&self, doc: &mut GroupDoc) -> io::Result<Actor> {
        let (old, new) = (&self.old, &self.new);
        let member = match (actors::find(doc, old), actors::find(doc, new)) {
            (Some(member), None) | (None, Some(member))
                if doc.generation == self.group_generation
                    && actors::generation_identity(member) == self.generation =>
            {
                member
            }
            _ => return Err(io::Error::other("Actor membership changed during rename")),
        };
        if member.id == *new {
            return Ok(member.clone());
        }
        for key in [RUNTIME_STATES_KEY, actors::WEB_MODEL_BROWSER_TARGETS_KEY] {
            if let Some(states) = doc.extra.get_mut(key).and_then(Value::as_object_mut) {
                if states.contains_key(new) {
                    return Err(io::Error::other("Destination already has runtime state"));
                }
                if let Some(state) = states.remove(old) {
                    states.insert(new.clone(), state);
                }
            }
        }
        let actor = doc
            .actors
            .iter_mut()
            .find(|a| a.id == *old)
            .expect("checked actor");
        actor.id.clone_from(new);
        actor.updated_at.clone_from(&self.ts);
        Ok(actor.clone())
    }

    fn event(&self, group_id: &str) -> Event {
        let mut event = Event::new("actor.rename", group_id);
        event.id.clone_from(&self.id);
        event.ts.clone_from(&self.ts);
        event.by = "user".into();
        event.data = json!({
            "actor_id": self.old,
            "new_actor_id": self.new,
            "generation": self.generation,
            "intent_id": self.id,
            "task_ids": self.steps.task_ids,
            "cursor_event_id": self.steps.cursor_event_id,
        })
        .as_object()
        .expect("rename data")
        .clone();
        event
    }

    fn move_files(&self, files: &Files) -> io::Result<()> {
        for name in &self.steps.files {
            let (from, to) = files
                .get(name)
                .ok_or_else(|| io::Error::other("Unknown Actor file"))?;
            match (from.try_exists()?, to.try_exists()?) {
                (true, false) => std::fs::rename(from, to)?,
                (false, true) => {}
                _ => return Err(io::Error::other("Ambiguous Actor file during rename")),
            }
            boundary(name);
            if name == "runtime_sessions" {
                let mut receipt: Value = read_json(to)?;
                if receipt["actor_id"] == self.old {
                    receipt["actor_id"] = json!(self.new);
                    write_json_committed(to, &receipt)?;
                } else if receipt["actor_id"] != self.new {
                    return Err(io::Error::other("Saved Actor identity does not match"));
                }
                boundary("receipt");
            }
        }
        Ok(())
    }
}

fn pending_has_fact(path: &Path, event: &Event) -> io::Result<bool> {
    let mut found = false;
    ledger::visit_newest_first(path, |candidate| {
        if candidate.kind == "actor.rename"
            && candidate.data.get("intent_id") == event.data.get("intent_id")
        {
            found = true;
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })?;
    Ok(found)
}

fn apply(
    home: &HomeLayout,
    id: &str,
    start: Option<(&Actor, &str)>,
) -> io::Result<Option<(Actor, Event)>> {
    let store = GroupStore::new(home.clone())?;
    let pending = store.state_dir(id)?.join(PENDING);
    let ledger = store.ledger_path(id)?;
    let plan = store.mutate_with_rollforward(
        id,
        |doc| {
            let (intent, paths) = if let Some((actor, new)) = start {
                if pending.try_exists()?
                    || actors::find(doc, &actor.id) != Some(actor)
                    || actors::find(doc, new).is_some()
                {
                    return Err(io::Error::other("Actor membership changed during rename"));
                }
                if ledger.try_exists()? && !ledger.is_file() {
                    return Err(io::Error::other("Expected a ledger file"));
                }
                let paths = files(home, id, &actor.id, new)?;
                (Intent::prepare(home, doc, actor, new, &paths)?, paths)
            } else {
                if !pending.try_exists()? {
                    return Ok(None);
                }
                let intent: Intent = read_json(&pending)?;
                if actors::validate_actor_id(&intent.old)? != intent.old
                    || actors::validate_actor_id(&intent.new)? != intent.new
                {
                    return Err(io::Error::other("Invalid saved Actor ID"));
                }
                let paths = files(home, id, &intent.old, &intent.new)?;
                (intent, paths)
            };
            let actor = intent.rename_member(doc)?;
            if start.is_some() {
                write_json(&pending, &intent)?;
                boundary("intent");
            }
            let event = intent.event(id);
            Ok(Some((actor, event, intent, paths)))
        },
        |(_, event, intent, paths)| {
            boundary("group");
            ContextStore::new(home.clone())?.rename_actor(id, &intent.old, &intent.new)?;
            boundary("context");
            inbox::rename_cursor(home, id, &intent.old, &intent.new)?;
            boundary("cursor");
            intent.move_files(paths)?;
            // A fresh intent owns a new event ID. Only a retry can have appended it.
            if start.is_some() || !pending_has_fact(&ledger, event)? {
                ledger::append(&ledger, event)?;
            }
            boundary("ledger");
            std::fs::remove_file(&pending)?;
            boundary("clear");
            Ok(())
        },
    )?;
    Ok(plan.map(|(actor, event, _, _)| (actor, event)))
}

pub(crate) fn recover_pending(home: &HomeLayout, id: &str) -> Result<(), OpError> {
    if cccc_core::group::validate_group_id(id).is_err() {
        return Ok(());
    }
    let pending = pending_path(home, id);
    let failed = |error: io::Error| {
        OpError::new(
            "rename_recovery_failed",
            format!(
                "Cannot resume actor rename from {}: {error}",
                pending.display()
            ),
        )
    };
    if pending.try_exists().map_err(failed)? {
        apply(home, id, None).map_err(failed)?;
    }
    Ok(())
}

fn boundary(_step: &str) {
    #[cfg(test)]
    if std::env::var("CCCC_TEST_RENAME_EXIT").as_deref() == Ok(_step) {
        // Exit without unwinding, dropping guards or running cleanup.
        std::process::exit(86);
    }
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

        fn request(&self, op: &str, args: Value) -> DaemonResponse {
            let mut args = args.as_object().expect("args").clone();
            args.insert("group_id".into(), json!(self.group.group_id));
            args.entry("by").or_insert(json!("user"));
            crate::handle_request(
                &self.home,
                &DaemonRequest {
                    v: 1,
                    op: op.into(),
                    args,
                },
            )
        }

        fn rename(&self, old: &str, new: &str, by: &str) -> DaemonResponse {
            self.request(
                "actor_rename",
                json!({"by":by,"actor_id":old,"new_actor_id":new}),
            )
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
    fn corrupt_rename_intent_allows_reads_and_stops_but_blocks_writes() {
        let f = Fixture::new();
        let marker = pending_path(&f.home, &f.group.group_id);
        std::fs::write(&marker, b"{").expect("corrupt intent");
        crate::ops::runtime_restore::restore_running(&f.home).expect("daemon startup");
        for (op, args) in [
            ("group_update", json!({"topic":"blocked"})),
            (
                "actor_update",
                json!({"actor_id":"first","title":"blocked"}),
            ),
            ("actor_start", json!({"actor_id":"first"})),
        ] {
            let error = f.request(op, args).error.expect("blocked write");
            assert_eq!(error.code, "rename_recovery_failed", "{op}");
            assert!(
                error.message.contains(&marker.display().to_string()),
                "{op}"
            );
        }
        assert_eq!(f.load().topic, f.group.topic);
        for (op, args) in [
            ("actor_list", json!({})),
            ("inbox_peek", json!({"actor_id":"first"})),
            ("inbox_read", json!({"actor_id":"first"})),
            ("actor_stop", json!({"actor_id":"first"})),
            ("group_stop", json!({})),
        ] {
            let response = f.request(op, args);
            assert!(response.ok, "{op}: {:?}", response.error);
        }
        assert_eq!(f.load().state, cccc_contracts::GroupState::Stopped);
        assert_eq!(
            std::fs::read_to_string(&marker).expect("intent retained"),
            "{"
        );
    }

    #[test]
    fn interrupted_rename_reports_resume_and_retries_only_on_write() {
        let f = Fixture::new();
        let marker = pending_path(&f.home, &f.group.group_id);
        // The cursor lock is acquired only after saving the renamed member.
        let lock = marker.with_file_name("read_cursors.json.lock");
        std::fs::create_dir(&lock).expect("block cursor migration");
        let error = f
            .rename("first", "second", "user")
            .error
            .expect("interrupted");
        assert!(
            error
                .message
                .contains("rename will resume on the next group operation")
        );
        assert_eq!(f.load().actors[0].id, "second");
        std::fs::remove_dir(&lock).expect("allow cursor migration");
        assert!(f.request("actor_list", json!({})).ok);
        assert!(marker.exists());
        let updated = f.request("group_update", json!({"topic":"updated"}));
        assert!(updated.ok, "{:?}", updated.error);
        assert!(!marker.exists());
        assert_eq!(f.load().topic, "updated");
    }

    #[test]
    fn rename_recovers_after_each_process_exit() {
        // The parent owns the temporary home. The child exits while it
        // still holds the Group lock, so no in-process cleanup can help.
        if let Some(root) = std::env::var_os("CCCC_TEST_RENAME_HOME") {
            let home = HomeLayout::from_path(PathBuf::from(root)).expect("child home");
            let id = std::env::var("CCCC_TEST_RENAME_GROUP").expect("child group");
            let response=crate::handle_request(&home,&DaemonRequest{
                v:1,op:"actor_rename".into(),
                args:json!({"by":"user","group_id":id,"actor_id":"first","new_actor_id":"second"}).as_object().expect("args").clone()
            });
            panic!("rename did not reach exit point: {:?}", response.error);
        }
        let points = [
            "intent",
            "group",
            "context",
            "cursor",
            "environment",
            "runtime_sessions",
            "receipt",
            "ledger",
            "clear",
        ];
        for (index, point) in points.into_iter().enumerate() {
            let f = Fixture::new();
            let id = &f.group.group_id;
            let store = GroupStore::new(f.home.clone()).expect("store");
            let marker = store.state_dir(id).expect("state").join(PENDING);
            f.record();
            let env = BTreeMap::from([("EXAMPLE_SETTING".to_owned(), "fixture-only".to_owned())]);
            actor_secrets::replace(&f.home, id, "first", env.clone()).expect("private env");
            let contexts = ContextStore::new(f.home.clone()).expect("context");
            let task = json!({"op":"task.create","title":"assignment","assignee":"first","handoff_to":"first"});
            contexts
                .sync(
                    id,
                    &[task.as_object().expect("task").clone()],
                    None,
                    "first",
                    false,
                )
                .expect("assignment");
            let mail = || {
                f.append(
                    "chat.message",
                    json!({"message_mode":"mail","to":["first"],"text":"mail"}),
                )
            };
            let read = mail();
            inbox::consume_unread(&f.home, &f.group, "first", "first", 1).expect("consume");
            let unread = mail();
            let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "ops::actors::rename::tests::rename_recovers_after_each_process_exit",
                    "--nocapture",
                ])
                .env("CCCC_TEST_RENAME_EXIT", point)
                .env("CCCC_TEST_RENAME_HOME", f.home.root())
                .env("CCCC_TEST_RENAME_GROUP", id)
                .status()
                .expect("child");
            assert_eq!(child.code(), Some(86), "{point}");
            assert_eq!(marker.exists(), point != "clear", "{point}");
            if point != "clear" {
                assert!(
                    !std::fs::read_to_string(&marker)
                        .expect("intent")
                        .contains("fixture-only")
                );
            }
            if index % 2 == 0 {
                crate::ops::runtime_restore::settle_stranded(&f.home).expect("startup");
            } else {
                let updated = f.request("group_update", json!({"topic":"updated"}));
                assert!(updated.ok, "{point}: {:?}", updated.error);
            }
            assert!(!marker.exists(), "{point}");
            let listed = f.request("actor_list", json!({}));
            assert!(listed.ok, "{point}: {:?}", listed.error);
            assert_eq!(listed.result["actors"][0]["id"], "second");
            recover_pending(&f.home, id).expect("second pass");
            let group = f.load();
            assert!(actors::find(&group, "first").is_none());
            assert_eq!(group.actors.len(), 2);
            let renamed = actors::find(&group, "second").expect("renamed");
            assert_eq!(
                actors::generation_identity(renamed),
                actors::generation_identity(&f.group.actors[0])
            );
            let task = &contexts.load(id).expect("load tasks").tasks[0];
            assert_eq!(task["assignee"], "second");
            assert_eq!(task["handoff_to"], "second");
            assert_eq!(task["rev"], 2);
            assert!(
                inbox::cursor(&f.home, id, "first")
                    .expect("old cursor")
                    .is_none()
            );
            assert_eq!(
                inbox::cursor(&f.home, id, "second")
                    .expect("cursor")
                    .as_ref(),
                Some(&read.id)
            );
            assert_eq!(
                inbox::list_unread(&f.home, &group, "second", 10).expect("unread"),
                vec![unread]
            );
            assert!(
                actor_secrets::values(&f.home, id, "first")
                    .expect("old env")
                    .is_empty()
            );
            assert_eq!(
                actor_secrets::values(&f.home, id, "second").expect("new env"),
                env
            );
            assert!(
                runtime_session::snapshot(&f.home, id, "first")
                    .expect("old receipt")
                    .is_none()
            );
            let receipt = runtime_session::snapshot(&f.home, id, "second")
                .expect("receipt")
                .expect("new");
            assert_eq!(receipt["actor_id"], "second");
            let attempt = runtime_session::prepare_codex_app_thread(
                &f.home,
                id,
                "second",
                f.temp.path(),
                &renamed.command,
                &renamed.env,
            )
            .expect("prepare")
            .expect("resume");
            assert_eq!(attempt.session_id, "thread-1");
            let facts = ledger::read_all(&f.path())
                .expect("events")
                .into_iter()
                .filter(|event| event.kind == "actor.rename")
                .collect::<Vec<_>>();
            assert_eq!(facts.len(), 1, "{point}");
            let fact = &facts[0];
            assert_eq!(fact.data["intent_id"], fact.id);
            assert_eq!(fact.data["task_ids"], json!([task["id"]]));
            assert_eq!(fact.data["cursor_event_id"], read.id);
        }
    }

    #[test]
    fn recovery_refuses_a_reused_actor_generation() {
        let f = Fixture::new();
        let id = &f.group.group_id;
        let store = GroupStore::new(f.home.clone()).expect("store");
        let marker = store.state_dir(id).expect("state").join(PENDING);
        let paths = files(&f.home, id, "first", "second").expect("paths");
        let intent = Intent::prepare(&f.home, &f.group, &f.group.actors[0], "second", &paths)
            .expect("intent");
        write_json(&marker, &intent).expect("save intent");
        store
            .mutate(id, |doc| {
                doc.actors[0].generation = "replacement".into();
                Ok(())
            })
            .expect("replacement");
        assert!(recover_pending(&f.home, id).is_err());
        assert_eq!(f.load().actors[0].id, "first");
        assert!(marker.exists());
    }

    #[test]
    fn rename_refuses_an_invalid_ledger_before_recording_intent() {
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
        let error = f
            .rename("first", "second", "user")
            .error
            .expect("invalid ledger");
        assert!(!error.message.contains("will resume"));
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
