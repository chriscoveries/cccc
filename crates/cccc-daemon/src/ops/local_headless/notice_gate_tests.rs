//! Early Mail-notice admission against a managed session driven by real turn
//! events delivered through the provider reader's entry point.

use super::*;
use crate::ops::codex_voice_analyst::AnalystSession;
use cccc_core::GroupStore;
use cccc_core::context::ContextStore;
use serde_json::Value;
use serde_json::json;
use std::sync::Barrier;

// The Claude fixture resolves a control socket from its config directory;
// keep the directory for as long as the session lives.
fn session_for_group(
    temp: &std::path::Path,
    group_id: &str,
) -> (Session, super::control_fixture::ControlDirectory) {
    let config = temp.canonicalize().expect("config");
    let (_listener, directory) = super::control_fixture::bind(&config);
    let session = Session {
        home: HomeLayout::from_path(config.join("home")).expect("home"),
        group_id: group_id.into(),
        actor_id: "peer".into(),
        workspace: Default::default(),
        managed: Arc::new(AnalystSession::claude_for_shutdown_test(
            &config,
            "abcdef09",
            Vec::new(),
            false,
        )),
        has_terminal: AtomicBool::new(true),
        viewer: Mutex::new(None),
        status: Mutex::new(HeadlessStatus {
            status: "idle".into(),
            reason: None,
            task_id: None,
            updated_at: String::new(),
            pid: None,
        }),
        stopped: AtomicBool::new(false),
        stop_lock: Mutex::new(()),
        startup_prompt: Mutex::new(None),
        active_turn: Mutex::new(None),
        journal_private: Vec::new(),
    };
    (session, directory)
}

fn session(temp: &std::path::Path) -> (Session, super::control_fixture::ControlDirectory) {
    session_for_group(temp, "g_notice")
}

fn operation(value: Value) -> Map<String, Value> {
    value.as_object().expect("operation").clone()
}

fn event(kind: &str, data: serde_json::Value) -> Event {
    let mut event = Event::new(kind, "g_notice");
    event.data = data.as_object().cloned().expect("data");
    event
}

fn notice_due_in(seconds: i64) -> Event {
    let deliver_by = chrono::Utc::now() + chrono::Duration::seconds(seconds);
    let mut notice = event(
        "system.notify",
        json!({"kind":"mail_notice","context":{"deliver_by":deliver_by.to_rfc3339()}}),
    );
    notice.by = "system".into();
    notice
}

/// An early notice still within its hold window.
fn notice() -> Event {
    notice_due_in(3600)
}

fn send() -> Event {
    event("chat.message", json!({"text":"work"}))
}

fn turn(session: &Session, method: &str, id: &str) {
    super::super::output::handle_message(
        session,
        json!({"method":method,"params":{"turn":{"id":id}}}),
    );
}

fn accept(session: &Session, events: &[Event]) -> BatchSubmission {
    session.admit_batch(events, || BatchSubmission::Accepted(None))
}

#[tokio::test]
async fn early_notices_wait_for_the_running_turn_and_land_once_it_completes() {
    let temp = tempfile::tempdir().expect("tempdir");
    let (session, _control) = session(temp.path());
    assert!(
        session.ready_for_mail_notice(),
        "an idle Actor takes notices"
    );
    turn(&session, "turn/started", "turn-1");
    assert!(!session.ready_for_mail_notice());
    assert_eq!(accept(&session, &[notice()]), BatchSubmission::Withheld);
    turn(&session, "turn/completed", "turn-1");
    assert_eq!(
        accept(&session, &[notice()]),
        BatchSubmission::Accepted(None)
    );
}

#[tokio::test]
async fn only_early_notices_are_held_and_never_with_real_messages() {
    let temp = tempfile::tempdir().expect("tempdir");
    let (session, _control) = session(temp.path());
    session.set_status("waiting", None);
    assert_eq!(accept(&session, &[notice()]), BatchSubmission::Withheld);
    let mut ordinary = notice();
    ordinary.by = "user".into();
    assert_eq!(
        accept(&session, &[ordinary]),
        BatchSubmission::Accepted(None)
    );
    // A notice sent at the busy delay carries no hold window.
    let mut busy_notice = event("system.notify", json!({"kind":"mail_notice","context":{}}));
    busy_notice.by = "system".into();
    assert_eq!(
        accept(&session, &[busy_notice]),
        BatchSubmission::Accepted(None)
    );
    // A mixed batch carries real messages the sender wants delivered now.
    assert_eq!(
        accept(&session, &[send(), notice()]),
        BatchSubmission::Accepted(None)
    );
    // Once the busy delay has passed a notice goes out as it always did.
    assert_eq!(
        accept(&session, &[notice_due_in(-1)]),
        BatchSubmission::Accepted(None)
    );
}

#[tokio::test]
async fn stale_idle_admission_does_not_fence_inbound_mail_or_two_task_assignments() {
    let temp = tempfile::tempdir().expect("tempdir");
    let config = temp.path().canonicalize().expect("config");
    let home = HomeLayout::from_path(config.join("home")).expect("home");
    home.initialize().expect("initialize home");
    let groups = GroupStore::new(home.clone()).expect("groups");
    let group = groups.create("admission race", "").expect("group");
    let group_id = group.group_id;
    let (session, _control) = session_for_group(temp.path(), &group_id);
    let store = ContextStore::new(home).expect("context store");

    // Two tasks are already active but unassigned. A dispatcher assigns one
    // task; the other task has its own revision and can be assigned separately.
    let created = store
        .sync(
            &group_id,
            &[
                operation(json!({"op":"task.create","title":"first","status":"active"})),
                operation(json!({"op":"task.create","title":"second","status":"active"})),
            ],
            None,
            "user",
            false,
        )
        .expect("create tasks");
    let task_ids = created
        .context
        .tasks
        .iter()
        .filter_map(|task| task.get("id").and_then(Value::as_str).map(str::to_owned))
        .collect::<Vec<_>>();
    assert_eq!(task_ids.len(), 2);

    // Both dispatchers read the same Actor as idle before either writes.
    assert!(
        session.ready_for_mail_notice(),
        "first dispatcher sees the Actor idle"
    );
    assert!(
        session.ready_for_mail_notice(),
        "second dispatcher sees the Actor idle"
    );
    let before = store.load(&group_id).expect("load before");
    let expected_rev = before.tasks[0]["rev"].as_u64().expect("task revision");
    assert!(
        before
            .tasks
            .iter()
            .all(|task| task["rev"].as_u64() == Some(expected_rev)),
        "both dispatchers read the same task revision"
    );

    // The outer gate reads readiness and then runs the send closure. An
    // ordinary inbound message enters in that window; only early Mail notices
    // are held, so this message is admitted while the Actor is still idle.
    let delivered = session.admit_batch(&[notice()], || {
        assert_eq!(
            session.admit_batch(&[send()], || BatchSubmission::Accepted(None)),
            BatchSubmission::Accepted(None),
            "ordinary inbound delivery is not gated by readiness"
        );

        // Both dispatchers assign their task at the same point, each with the
        // revision it read above. The checks are per task, so both succeed.
        let barrier = Arc::new(Barrier::new(2));
        let outcomes = std::thread::scope(|scope| {
            let handles = task_ids
                .iter()
                .cloned()
                .map(|task_id| {
                    let store = store.clone();
                    let group_id = group_id.clone();
                    let barrier = Arc::clone(&barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        store
                            .sync(
                                &group_id,
                                &[operation(json!({
                                    "op":"task.update",
                                    "task_id":task_id,
                                    "assignee":"peer",
                                    "waiting_on":"actor",
                                    "if_task_rev":expected_rev
                                }))],
                                None,
                                "user",
                                false,
                            )
                            .map(|_| ())
                            .map_err(|error| error.to_string())
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("dispatcher"))
                .collect::<Vec<_>>()
        });
        assert!(
            outcomes.iter().all(Result::is_ok),
            "both per-task revision checks must succeed: {outcomes:?}"
        );
        BatchSubmission::Accepted(None)
    });
    assert_eq!(delivered, BatchSubmission::Accepted(None));
    assert!(
        session.ready_for_mail_notice(),
        "task assignment does not refresh the readiness snapshot"
    );

    let after = store.load(&group_id).expect("load after");
    for task_id in task_ids {
        let task = after
            .tasks
            .iter()
            .find(|task| task.get("id").and_then(Value::as_str) == Some(task_id.as_str()))
            .expect("assigned task");
        assert_eq!(task["assignee"], "peer");
        assert_eq!(task["waiting_on"], "actor");
        assert_eq!(task["status"], "active");
        assert_eq!(task["rev"].as_u64(), Some(expected_rev + 1));
    }
}
