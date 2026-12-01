use cccc_contracts::{Actor, ActorRuntime, DaemonRequest, GroupState, RunnerKind};
use cccc_core::{GroupStore, HomeLayout, Scope, actors, inbox, ledger};
use serde_json::{Map, json};

use crate::dispatch_concurrency::DispatchLocks;

use super::{actor_delivery, actor_runtime, runtime_restore};

#[test]
fn restore_migrates_legacy_actor_scope_paths_even_for_stopped_groups() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("restore migration", "").expect("group");
    let project = temp.path().join("project");
    std::fs::create_dir(&project).expect("project");
    store
        .mutate(&group.group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: project.to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.default_scope_key = project.to_string_lossy().into_owned();
            actors::add(group, actor)
        })
        .expect("legacy actor");

    runtime_restore::restore_running(&home).expect("restore");

    let stored = store.load(&group.group_id).expect("stored group");
    assert_eq!(stored.actors[0].default_scope_key, "s_project");
}

#[test]
fn pty_actor_start_without_a_scope_is_rejected() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("missing scope", "").expect("group");
    let group_id = group.group_id.clone();
    store
        .mutate(&group_id, |group| {
            let mut actor = Actor::new("peer1");
            actor.runtime = ActorRuntime::Custom;
            actor.runner = RunnerKind::Pty;
            actor.command = vec!["sh".into(), "-c".into(), "sleep 5".into()];
            actors::add(group, actor)
        })
        .expect("actor");

    let response = request(&home, "actor_start", &group_id);
    assert!(!response.ok);
    assert_eq!(
        response.error.expect("missing scope error").code,
        "missing_project_root"
    );
    assert!(actor_runtime::status(&group_id, "peer1").is_none());
    let stored = store.load(&group_id).expect("stored group");
    assert!(!stored.running);
    assert_eq!(stored.state, GroupState::Active);
}

#[test]
fn restores_enabled_actors_for_persisted_running_groups() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("restore", "").expect("group");
    let group_id = group.group_id.clone();
    store
        .mutate(&group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: temp.path().to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.default_scope_key = "s_project".into();
            actor.runtime = ActorRuntime::Custom;
            actor.runner = RunnerKind::Pty;
            actor.command = vec!["sh".into(), "-c".into(), "sleep 5".into()];
            actors::add(group, actor)?;
            let mut unavailable = Actor::new("peer-unavailable");
            unavailable.default_scope_key = "s_detached".into();
            unavailable.runtime = ActorRuntime::Custom;
            unavailable.runner = RunnerKind::Pty;
            unavailable.command = vec!["sh".into(), "-c".into(), "sleep 5".into()];
            actors::add(group, unavailable)?;
            group.running = true;
            group.state = GroupState::Active;
            Ok(())
        })
        .expect("configure group");

    assert!(runtime_restore::restore_running(&home).is_ok());
    assert!(actor_runtime::status(&group_id, "peer1").is_some_and(|status| status.running));
    assert!(actor_runtime::status(&group_id, "peer-unavailable").is_none());
    let restored = store.load(&group_id).expect("restored group");
    assert_eq!(restored.actors[0].default_scope_key, "s_project");
    assert_eq!(restored.actors[1].default_scope_key, "s_detached");
    cccc_runtime::stop(&group_id, "peer1").expect("stop");
}

#[cfg(unix)]
#[tokio::test]
async fn detached_restore_waits_for_the_group_mutation_lock() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("serialized restore", "").expect("group");
    let group_id = group.group_id.clone();
    let marker = temp.path().join("restored-while-locked");
    store
        .mutate(&group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: temp.path().to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.runtime = ActorRuntime::Custom;
            actor.runner = RunnerKind::Pty;
            actor.command = vec![
                "sh".into(),
                "-c".into(),
                ": > \"$CCCC_TEST_RESTORE_MARKER\"; sleep 2".into(),
            ];
            actor.env.insert(
                "CCCC_TEST_RESTORE_MARKER".into(),
                marker.to_string_lossy().into_owned(),
            );
            actors::add(group, actor)?;
            group.running = true;
            group.state = GroupState::Active;
            Ok(())
        })
        .expect("configure group");

    let locks = DispatchLocks::default();
    let permit = locks.group_write(&group_id).await;
    runtime_restore::spawn(home.clone(), locks.clone());
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;

    assert!(
        !marker.exists(),
        "detached restore bypassed an in-progress group mutation"
    );
    drop(permit);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !marker.exists() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(
        marker.exists(),
        "restore did not resume after the group lock"
    );
    cccc_runtime::stop(&group_id, "peer1").expect("stop");
}

#[test]
fn restore_recovers_one_pending_send_without_advancing_read_cursor() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("restore unread", "").expect("group");
    let group_id = group.group_id.clone();
    store
        .mutate(&group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: temp.path().to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.runtime = ActorRuntime::Custom;
            actor.runner = RunnerKind::Pty;
            actor.submit = cccc_contracts::ActorSubmit::Newline;
            actor.command = vec![
                "sh".into(),
                "-c".into(),
                "stty -echo; IFS= read -r preamble; IFS= read -r message; printf 'RESTORED:%s' \"$message\"; sleep 2".into(),
            ];
            actors::add(group, actor)?;
            group.running = true;
            group.state = GroupState::Active;
            Ok(())
        })
        .expect("configure group");
    let mut event = cccc_contracts::Event::new("chat.message", &group_id);
    event.by = "user".into();
    event.data = json!({"to":["peer1"],"text":"message-before-restart","message_mode":"send"})
        .as_object()
        .cloned()
        .expect("event data");
    ledger::append(&store.ledger_path(&group_id).expect("ledger"), &event).expect("message");

    runtime_restore::restore_running(&home).expect("restore");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        let events =
            ledger::read_all(&store.ledger_path(&group_id).expect("ledger")).expect("events");
        if events.iter().any(|delivery| {
            delivery.kind == "runtime.delivery"
                && delivery.data["source_event_id"] == event.id
                && delivery.data["actor_id"] == "peer1"
                && delivery.data["state"] == "accepted"
        }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "restored actor did not accept the pending Send"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(
        inbox::cursor(&home, &group_id, "peer1")
            .expect("cursor")
            .is_none()
    );

    actor_delivery::shutdown_actor(&group_id, "peer1");
    let _ = cccc_runtime::stop(&group_id, "peer1");
}

#[test]
fn relaunch_preserves_runtime_metadata_but_new_session_clears_it() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("session lifecycle", "").expect("group");
    let group_id = group.group_id.clone();
    store
        .mutate(&group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: temp.path().to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.runtime = ActorRuntime::Custom;
            actor.runner = RunnerKind::Pty;
            actor.command = vec!["sh".into(), "-c".into(), "sleep 5".into()];
            actors::add(group, actor)
        })
        .expect("actor");
    let session_path = store
        .state_dir(&group_id)
        .expect("state")
        .join("runtime_sessions/peer1.json");
    cccc_core::fs::write_json(
        &session_path,
        &json!({
            "runtime":"custom",
            "status":"usable",
            "resume_eligible":true,
            "provider_session_id":"019eece8-8c6d-7811-a700-26593825ae2d"
        }),
    )
    .expect("metadata");

    assert!(request(&home, "actor_restart", &group_id).ok);
    assert!(session_path.is_file());

    assert!(request(&home, "actor_new_session", &group_id).ok);
    assert!(!session_path.exists());
    cccc_runtime::stop(&group_id, "peer1").expect("stop");
}

#[test]
fn new_session_ledger_failure_restores_runtime_metadata_and_stops_replacement() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("session rollback", "").expect("group");
    let group_id = group.group_id.clone();
    store
        .mutate(&group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: temp.path().to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.runtime = ActorRuntime::Custom;
            actor.runner = RunnerKind::Pty;
            actor.command = vec!["sh".into(), "-c".into(), "sleep 5".into()];
            actors::add(group, actor)
        })
        .expect("actor");
    let session_path = store
        .state_dir(&group_id)
        .expect("state")
        .join("runtime_sessions/peer1.json");
    cccc_core::fs::write_json(
        &session_path,
        &json!({
            "runtime":"custom",
            "status":"usable",
            "resume_eligible":true,
            "provider_session_id":"019eece8-8c6d-7811-a700-26593825ae2d"
        }),
    )
    .expect("metadata");
    let ledger_path = store.ledger_path(&group_id).expect("ledger");
    std::fs::remove_file(&ledger_path).expect("remove ledger");
    std::fs::create_dir(&ledger_path).expect("block ledger append");

    let response = request(&home, "actor_new_session", &group_id);

    assert!(
        !response.ok,
        "corrupt ledger unexpectedly accepted new session"
    );
    let restored: serde_json::Value =
        cccc_core::fs::read_json(&session_path).expect("restored metadata");
    assert_eq!(
        restored["provider_session_id"],
        "019eece8-8c6d-7811-a700-26593825ae2d"
    );
    assert!(
        actor_runtime::status(&group_id, "peer1").is_none_or(|status| !status.running),
        "replacement runtime survived failed commit"
    );
}

pub(super) fn request(
    home: &HomeLayout,
    op: &str,
    group_id: &str,
) -> cccc_contracts::DaemonResponse {
    crate::handle_request(
        home,
        &DaemonRequest {
            v: 1,
            op: op.into(),
            args: Map::from_iter([
                ("group_id".into(), json!(group_id)),
                ("actor_id".into(), json!("peer1")),
                ("by".into(), json!("user")),
            ]),
        },
    )
}

#[cfg(target_os = "linux")]
fn isolated_devin(test: &str) -> bool {
    const CHILD: &str = "CCCC_TEST_DEVIN_SESSION_RESUME";
    if std::env::var(CHILD).ok().as_deref() == Some(test) {
        return false;
    }
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().expect("isolated process");
    let launcher = temp.path().join("cccc");
    std::fs::write(&launcher, "#!/bin/sh\nexit 0\n").expect("fixture launcher");
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700))
        .expect("launcher permissions");
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args([
            &format!("ops::actor_runtime_tests::{test}"),
            "--exact",
            "--nocapture",
        ])
        .env(CHILD, test)
        .env("CCCC_RUNTIME_RESUME", "1")
        .env("CCCC_LAUNCHER_PATH", launcher)
        .env("CCCC_HOME", temp.path().join("cccc-home"))
        .env("HOME", temp.path().join("provider-home"))
        .env("USERPROFILE", temp.path().join("provider-home"))
        .output()
        .expect("isolated test");
    crate::ops::isolated_test::assert_one_passed(output, test);
    true
}

#[cfg(target_os = "linux")]
fn fake_devin_runtime(temp: &tempfile::TempDir) -> (std::path::PathBuf, std::path::PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let bin = temp.path().join("fake-devin-bin");
    let state = temp.path().join("fake-devin-state");
    std::fs::create_dir_all(&bin).expect("fake bin");
    std::fs::create_dir_all(&state).expect("fake state");
    let script = bin.join("fake-devin");
    std::fs::write(
        &script,
        r#"#!/bin/sh
state=${FAKE_DEVIN_STATE:?missing state}
if [ "$1" = mcp ]; then
    printf '{"mcpServers":{"cccc":{"command":"%s","args":["mcp"]}}}\n' "$CCCC_CLI"
    exit 0
fi
if [ "$1" = list ]; then
    if [ -f "$state/list.json" ]; then cat "$state/list.json"; else printf '[]\n'; fi
    exit 0
fi
count=0
if [ -f "$state/count" ]; then count=$(cat "$state/count"); fi
count=$((count + 1))
printf '%s\n' "$count" > "$state/count"
printf '%s\n' "$*" >> "$state/launches"
resume=0
for arg in "$@"; do
    case "$arg" in -r|--resume|--resume=*|-c|--continue) resume=1 ;; esac
done
if [ "$resume" -eq 0 ]; then
    now=$(date +%s)
    store=${DEVIN_SESSIONS_DIR:?missing session store}/cli
    mkdir -p "$store/session_locks"
    # The store may also list another launch in the same workspace. Only
    # this one holds a matching lock plus database descriptor.
    exec 3>"$store/sessions.db"
    exec 4>"$store/session_locks/fake-$count.lock"
    printf '[{"id":"foreign-%s","last_activity_at":%s},{"id":"fake-%s","last_activity_at":%s}]\n' "$count" "$now" "$count" "$now" > "$state/list.json"
fi
sleep 60
"#,
    )
    .expect("fake devin");
    let mut permissions = script.metadata().expect("metadata").permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).expect("executable");
    std::fs::copy(&script, bin.join("devin")).expect("mcp probe copy");
    (script, state)
}

#[cfg(target_os = "linux")]
fn add_fake_devin_actor(
    store: &GroupStore,
    group_id: &str,
    temp: &tempfile::TempDir,
    script: &std::path::Path,
) {
    let store_a = temp.path().join("devin-store-a");
    store
        .mutate(group_id, |group| {
            group.scopes.push(Scope {
                scope_key: "s_project".into(),
                url: temp.path().to_string_lossy().into_owned(),
                label: "project".into(),
                git_remote: String::new(),
            });
            group.active_scope_key = "s_project".into();
            let mut actor = Actor::new("peer1");
            actor.runtime = ActorRuntime::Devin;
            actor.runner = RunnerKind::Pty;
            actor.command = vec![
                script.to_string_lossy().into_owned(),
                "--model".into(),
                "swe-test".into(),
            ];
            actor.env.insert(
                "PATH".into(),
                format!(
                    "{}:/usr/bin:/bin",
                    script.parent().expect("fake bin").display()
                ),
            );
            actor.env.insert(
                "FAKE_DEVIN_STATE".into(),
                temp.path()
                    .join("fake-devin-state")
                    .to_string_lossy()
                    .into_owned(),
            );
            actor.env.insert(
                "DEVIN_SESSIONS_DIR".into(),
                store_a.to_string_lossy().into_owned(),
            );
            actors::add(group, actor)
        })
        .expect("actor");
}

#[cfg(target_os = "linux")]
fn wait_for_condition(description: &str, mut ready: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    while !ready() {
        assert!(std::time::Instant::now() < deadline, "{description}");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[cfg(target_os = "linux")]
fn existing_receipt(store: &GroupStore, group_id: &str) -> Option<serde_json::Value> {
    cccc_core::fs::read_json(
        store
            .state_dir(group_id)
            .expect("state")
            .join("runtime_sessions/peer1.json"),
    )
    .ok()
}

#[cfg(target_os = "linux")]
fn receipt(store: &GroupStore, group_id: &str) -> serde_json::Value {
    existing_receipt(store, group_id).expect("Devin session receipt")
}

#[cfg(target_os = "linux")]
#[test]
fn devin_managed_restart_resumes_captured_session_and_new_session_stays_fresh() {
    if isolated_devin("devin_managed_restart_resumes_captured_session_and_new_session_stays_fresh")
    {
        return;
    }
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("devin resume", "").expect("group");
    let group_id = group.group_id.clone();
    let (script, state) = fake_devin_runtime(&temp);
    add_fake_devin_actor(&store, &group_id, &temp, &script);
    let launches = state.join("launches");

    assert!(request(&home, "actor_start", &group_id).ok);
    wait_for_condition("fresh Devin session was not captured", || {
        existing_receipt(&store, &group_id)
            .is_some_and(|receipt| receipt["provider_session_id"].as_str() == Some("fake-1"))
    });
    assert!(request(&home, "actor_restart", &group_id).ok);
    wait_for_condition("restart did not launch", || {
        std::fs::read_to_string(&launches)
            .map(|lines| lines.lines().count() >= 2)
            .unwrap_or(false)
    });
    let lines = std::fs::read_to_string(&launches).expect("launches");
    let second = lines.lines().nth(1).expect("restart launch");
    assert!(
        second.contains("-r fake-1"),
        "restart did not pass the captured id: {second}"
    );
    assert_eq!(receipt(&store, &group_id)["provider_session_id"], "fake-1");

    assert!(request(&home, "actor_new_session", &group_id).ok);
    wait_for_condition("new-session launch did not capture a fresh id", || {
        existing_receipt(&store, &group_id).is_some_and(|receipt| {
            receipt["provider_session_id"]
                .as_str()
                .is_some_and(|id| id != "fake-1" && id.starts_with("fake-"))
        })
    });
    let lines = std::fs::read_to_string(&launches).expect("launches");
    let third = lines.lines().nth(2).expect("new-session launch");
    assert!(
        !third.contains("-r "),
        "new-session unexpectedly resumed: {third}"
    );
    assert!(
        receipt(&store, &group_id)["replaced"].is_null(),
        "an explicit new session should not report its replacement as unexpected"
    );
    let _ = cccc_runtime::stop(&group_id, "peer1");
}

#[cfg(target_os = "linux")]
#[test]
fn devin_wrong_store_identity_starts_fresh_instead_of_resuming() {
    if isolated_devin("devin_wrong_store_identity_starts_fresh_instead_of_resuming") {
        return;
    }
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("devin wrong store", "").expect("group");
    let group_id = group.group_id.clone();
    let (script, state) = fake_devin_runtime(&temp);
    add_fake_devin_actor(&store, &group_id, &temp, &script);
    let launches = state.join("launches");

    assert!(request(&home, "actor_start", &group_id).ok);
    wait_for_condition("fresh Devin session was not captured", || {
        existing_receipt(&store, &group_id)
            .is_some_and(|receipt| receipt["provider_session_id"].as_str() == Some("fake-1"))
    });
    let store_b = temp.path().join("devin-store-b");
    store
        .mutate(&group_id, |group| {
            let actor = group
                .actors
                .iter_mut()
                .find(|actor| actor.id == "peer1")
                .expect("actor");
            actor.env.insert(
                "DEVIN_SESSIONS_DIR".into(),
                store_b.to_string_lossy().into_owned(),
            );
            Ok(())
        })
        .expect("change store");

    assert!(request(&home, "actor_restart", &group_id).ok);
    wait_for_condition(
        "wrong-store restart did not capture its fresh session",
        || {
            existing_receipt(&store, &group_id).is_some_and(|receipt| {
                receipt["provider_session_id"]
                    .as_str()
                    .is_some_and(|id| id != "fake-1" && id.starts_with("fake-"))
            })
        },
    );
    let lines = std::fs::read_to_string(&launches).expect("launches");
    let second = lines.lines().nth(1).expect("wrong-store restart");
    assert!(
        !second.contains("-r "),
        "wrong store unexpectedly resumed: {second}"
    );
    let receipt = receipt(&store, &group_id);
    assert!(
        receipt["replaced"]["reasons"]
            .as_array()
            .expect("replacement reasons")
            .iter()
            .any(|reason| reason == "launch_identity"),
        "wrong store was not reported as an identity change: {receipt}"
    );
    let _ = cccc_runtime::stop(&group_id, "peer1");
}
