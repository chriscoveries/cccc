use super::*;

struct RuntimeCleanup {
    group_id: String,
    actor_id: String,
}

impl Drop for RuntimeCleanup {
    fn drop(&mut self) {
        let _ = cccc_runtime::stop(&self.group_id, &self.actor_id);
    }
}

fn actor() -> ActorRef {
    ActorRef {
        group_id: "g_mcp_registry".into(),
        actor_id: "peer".into(),
        actor_created_at: "created".into(),
        generation: None,
    }
}

fn group() -> GroupDoc {
    serde_json::from_value(serde_json::json!({
        "v":1,"group_id":"g_mcp_registry","generation":"resource-generation",
        "title":"MCP fixture","created_at":"created","updated_at":"created"
    }))
    .expect("group fixture")
}

fn registry() -> (tempfile::TempDir, Registry) {
    let temp = tempfile::tempdir().expect("isolated binding home");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let registry = Registry::new(
        home,
        uuid::Uuid::new_v4().simple().to_string(),
        uuid::Uuid::new_v4().simple().to_string(),
    );
    (temp, registry)
}

fn report(binding: &Binding, source: char) -> Registration {
    Registration {
        registration: cccc_core::owned_mcp::REGISTRATION_API,
        instance: binding.instance.clone(),
        launch_id: binding.launch_id.clone(),
        version: "0.4.58".into(),
        source_id: source.to_string().repeat(64),
        mcp_contract: cccc_contracts::MCP_DAEMON_CONTRACT,
    }
}

#[test]
fn a_registration_cannot_invent_controlled_launch_provenance() {
    let (_temp, mut registry) = registry();
    let actor = actor();
    registry
        .reserve(&actor, &group(), false)
        .expect("uncontrolled launch");
    let binding = registry
        .binding(&actor.group_id, &actor.actor_id)
        .expect("binding");
    registry
        .register(
            NativeHost::capture(std::process::id()).expect("native"),
            report(&binding, 'a'),
        )
        .expect("observed sample");
    let sample = registry.snapshot(&actor).expect("snapshot");
    assert!(sample.initialized);
    assert_eq!(sample.source_controlled, Some(false));
    registry.forget(&actor);
    registry
        .reserve(&actor, &group(), true)
        .expect("controlled next launch");
    let sample = registry.snapshot(&actor).expect("next snapshot");
    assert_eq!(sample.source_controlled, Some(true));
    assert!(
        !sample.initialized,
        "new provenance does not relabel an old MCP"
    );
    assert_eq!(sample.processes.len(), 1);
}

struct Child(std::process::Child);
impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn reconnects_and_new_launches_cannot_erase_a_live_older_mcp() {
    let (_temp, mut registry) = registry();
    let actor = actor();
    registry
        .reserve(&actor, &group(), true)
        .expect("publish initial binding");
    let first = registry
        .binding(&actor.group_id, &actor.actor_id)
        .expect("reserved binding");
    let native = NativeHost::capture(std::process::id()).expect("test native identity");
    let old = report(&first, 'a');
    registry
        .register(native.clone(), old.clone())
        .expect("first registration");
    registry
        .register(native.clone(), old.clone())
        .expect("same process may repeat its registration");
    assert_eq!(
        registry.snapshot(&actor).expect("snapshot").processes.len(),
        1
    );
    assert_eq!(
        registry
            .register(native.clone(), report(&first, 'b'))
            .expect_err("a changed report must not overwrite a live image")
            .code,
        "mcp_identity_changed"
    );

    registry.forget(&actor);
    registry
        .reserve(&actor, &group(), true)
        .expect("publish next binding");
    let second = registry
        .binding(&actor.group_id, &actor.actor_id)
        .expect("new binding");
    assert_ne!(first.launch_id, second.launch_id);
    let before = registry.snapshot(&actor).expect("new launch snapshot");
    assert!(!before.initialized);
    assert_eq!(before.processes.len(), 1);
    assert_eq!(before.processes[0].report, old);
    assert_eq!(
        registry
            .register(native, old)
            .expect_err("a retired binding cannot initialize new tools")
            .code,
        "mcp_launch_unknown"
    );

    let mut child = Child(
        cccc_runtime::background_command("sleep")
            .arg("30")
            .spawn()
            .expect("local fixture process"),
    );
    let second_native = NativeHost::capture(child.0.id()).expect("second native identity");
    registry
        .register(second_native.clone(), report(&second, 'b'))
        .expect("second MCP instance");
    let both = registry.snapshot(&actor).expect("both instances");
    assert!(both.initialized);
    assert_eq!(both.processes.len(), 2);
    assert!(both.processes.iter().all(|process| process.observable));
    child.0.kill().expect("end fixture");
    child.0.wait().expect("reap fixture");
    assert!(second_native.has_exited());
    registry.refresh();
    let remaining = registry.snapshot(&actor).expect("pruned instances");
    assert_eq!(remaining.processes.len(), 1);
    assert_eq!(remaining.processes[0].report.launch_id, first.launch_id);
}

#[test]
fn an_unknown_or_incompatible_report_does_not_initialize_the_launch() {
    let (_temp, mut registry) = registry();
    let actor = actor();
    registry
        .reserve(&actor, &group(), true)
        .expect("publish binding");
    let binding = registry
        .binding(&actor.group_id, &actor.actor_id)
        .expect("reserved binding");
    let native = NativeHost::capture(std::process::id()).expect("native identity");
    let mut incompatible = report(&binding, 'a');
    incompatible.registration += 1;
    assert_eq!(
        registry
            .register(native.clone(), incompatible)
            .expect_err("unknown registration API")
            .code,
        "invalid_mcp_registration"
    );
    let mut unknown = report(&binding, 'a');
    unknown.launch_id = uuid::Uuid::new_v4().simple().to_string();
    assert_eq!(
        registry
            .register(native, unknown)
            .expect_err("unknown launch")
            .code,
        "mcp_launch_unknown"
    );
    let snapshot = registry.snapshot(&actor).expect("launch remains unknown");
    assert!(!snapshot.initialized);
    assert!(snapshot.processes.is_empty());
}

#[test]
fn exact_resumes_read_a_new_binding_from_the_same_locator() {
    let (_temp, mut registry) = registry();
    let actor = actor();
    let group = group();
    registry
        .reserve(&actor, &group, true)
        .expect("first launch");
    let file = registry
        .file(&actor.group_id, &actor.actor_id)
        .expect("locator");
    let first = Binding::read_file(&file).expect("first published binding");
    assert_eq!(
        registry.binding(&actor.group_id, &actor.actor_id),
        Some(first.clone())
    );
    registry.forget(&actor);
    assert!(
        file.is_file(),
        "Stop must preserve the descriptor's locator"
    );
    registry
        .reserve(&actor, &group, true)
        .expect("resume launch");
    assert_eq!(
        registry.file(&actor.group_id, &actor.actor_id),
        Some(file.clone())
    );
    let next = Binding::read_file(&file).expect("current contents, unchanged descriptor");
    assert_ne!(first.launch_id, next.launch_id);
    assert_eq!(
        registry.binding(&actor.group_id, &actor.actor_id),
        Some(next)
    );
    assert_eq!(
        registry
            .register(
                NativeHost::capture(std::process::id()).expect("native identity"),
                report(&first, 'a')
            )
            .expect_err("a stale descriptor value still fails closed")
            .code,
        "mcp_launch_unknown"
    );
}

#[test]
fn failed_publication_does_not_reserve_a_launch() {
    let (_temp, mut registry) = registry();
    let actor = actor();
    let group = group();
    let home = &registry.owner.as_ref().expect("actual owner").0;
    let file = binding_file(home, &group, &actor.actor_id, &actor.actor_created_at).expect("path");
    let parent = file.parent().expect("binding directory");
    std::fs::create_dir_all(parent.parent().expect("state directory")).expect("state");
    std::fs::write(parent, "blocks binding publication").expect("fault fixture");
    assert_eq!(
        registry
            .reserve(&actor, &group, true)
            .expect_err("unwritable publication")
            .code,
        "mcp_binding_unavailable"
    );
    assert!(registry.snapshot(&actor).is_none());
    assert!(registry.file(&actor.group_id, &actor.actor_id).is_none());
    assert_eq!(
        std::fs::read_to_string(parent).expect("fault remains"),
        "blocks binding publication"
    );
}

#[test]
fn unbound_non_case_mcp_peer_keeps_the_ordinary_path() {
    let (_temp, mut registry) = registry();
    let peer = NativeHost::capture(std::process::id()).expect("native fixture peer");
    assert!(
        !registry
            .classify_peer(&peer)
            .expect("non-case peer classification")
    );
}

#[test]
fn case_pty_authorization_requires_the_registered_process_and_active_launch() {
    use cccc_core::owned_mcp::{CASE_MCP_PROFILE_KEY, CaseMcpProfile};

    let (_temp, mut registry) = registry();
    let home = registry.owner.as_ref().expect("actual owner").0.clone();
    let store = GroupStore::new(home).expect("Group store");
    let mut group = store.create("Case fixture", "").expect("case Group");
    let mut actor_doc = cccc_contracts::Actor::new("peer");
    actor_doc.runtime = cccc_contracts::ActorRuntime::Custom;
    actor_doc.command = vec!["codex".into()];
    cccc_core::actors::add(&mut group, actor_doc.clone()).expect("member fixture");
    group.extra.insert(
        CASE_MCP_PROFILE_KEY.into(),
        serde_json::json!(CaseMcpProfile::INBOX_REPLY_V1),
    );
    store.save(&group).expect("publish enrollment");
    group = store
        .update_mcp_case_profile(&group.group_id, Some(CaseMcpProfile::INBOX_REPLY_V1))
        .expect("host-owned enrollment");
    let actor = ActorRef {
        group_id: group.group_id.clone(),
        actor_id: actor_doc.id.clone(),
        actor_created_at: actor_doc.created_at.clone(),
        generation: None,
    };
    let spec = cccc_runtime::LaunchSpec {
        group_id: group.group_id.clone(),
        actor_id: actor_doc.id.clone(),
        runner: cccc_contracts::RunnerKind::Pty,
        command: vec!["codex".into()],
        cwd: _temp.path().into(),
        env: Default::default(),
        cols: 80,
        rows: 24,
    };
    let launch = cccc_runtime::ActorLaunch {
        runtime: cccc_contracts::ActorRuntime::Custom,
        submit: actor_doc.submit.clone(),
    };
    registry
        .reserve_case_pty(&actor, &spec, &launch)
        .expect("publish scoped binding");
    let binding = registry
        .binding(&actor.group_id, &actor.actor_id)
        .expect("binding");

    let child_pid_file = _temp.path().join("case-mcp-child.pid");
    cccc_runtime::start_actor_with_history(
        cccc_runtime::LaunchSpec {
            group_id: actor.group_id.clone(),
            actor_id: actor.actor_id.clone(),
            runner: cccc_contracts::RunnerKind::Pty,
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                "env -i sleep 30 & echo $! > \"$CCCC_CASE_CHILD_PID_FILE\"; wait".into(),
            ],
            cwd: _temp.path().into(),
            env: BTreeMap::from([(
                "CCCC_CASE_CHILD_PID_FILE".into(),
                child_pid_file.to_string_lossy().into_owned(),
            )]),
            cols: 80,
            rows: 24,
        },
        cccc_runtime::HistoryConfig {
            path: _temp.path().join("pty-history"),
            max_bytes: 4096,
            hot_bytes: 4096,
            persist: false,
        },
        cccc_runtime::ActorLaunch {
            runtime: cccc_contracts::ActorRuntime::Custom,
            submit: actor_doc.submit.clone(),
        },
    )
    .expect("start fixture Custom PTY");
    let _runtime_cleanup = RuntimeCleanup {
        group_id: actor.group_id.clone(),
        actor_id: actor.actor_id.clone(),
    };
    let mut child_pid = None;
    for _ in 0..100 {
        if let Ok(value) = std::fs::read_to_string(&child_pid_file) {
            child_pid = value.trim().parse::<u32>().ok();
            if child_pid.is_some() {
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let native = NativeHost::capture(child_pid.expect("MCP fixture child pid"))
        .expect("live MCP fixture child");
    assert!(
        registry
            .classify_peer(&native)
            .expect("owner identifies an unbound case descendant"),
        "case descendant with no inherited CCCC context still requires its owner binding"
    );
    assert_eq!(
        registry
            .register(
                NativeHost::capture(std::process::id()).expect("unrelated native peer"),
                report(&binding, 'b'),
            )
            .expect_err("a copied launch locator cannot authorize an unrelated process")
            .code,
        "mcp_process_unowned"
    );
    registry
        .register(native.clone(), report(&binding, 'a'))
        .expect("register current process");
    let authorization = registry
        .authorize(&native, &binding.instance, &binding.launch_id)
        .expect("authorize current MCP");
    assert_eq!(authorization.group_id, group.group_id);
    assert_eq!(authorization.group_generation, group.generation);
    assert_eq!(authorization.actor_id, actor_doc.id);
    assert_eq!(authorization.actor_created_at, actor_doc.created_at);
    assert_eq!(
        authorization.case_profile,
        Some(CaseMcpProfile::InboxReplyV1)
    );

    let mut wrong_launch = binding.launch_id.clone();
    wrong_launch.push('x');
    assert_eq!(
        registry
            .authorize(&native, &binding.instance, &wrong_launch)
            .expect_err("a locator does not authorize another launch")
            .code,
        "mcp_launch_unknown"
    );
    registry.forget(&actor);
    assert_eq!(
        registry
            .authorize(&native, &binding.instance, &binding.launch_id)
            .expect_err("stopped launch loses authorization")
            .code,
        "mcp_launch_unknown"
    );
}

#[test]
fn unknown_case_profiles_fail_before_managed_launch_reservation() {
    use cccc_core::owned_mcp::CASE_MCP_PROFILE_KEY;

    let (_temp, mut registry) = registry();
    let actor = actor();
    let mut group = group();
    group
        .extra
        .insert(CASE_MCP_PROFILE_KEY.into(), serde_json::json!("widened"));
    assert_eq!(
        registry
            .reserve(&actor, &group, true)
            .expect_err("unknown policy must fail closed")
            .code,
        "mcp_scope_unavailable"
    );
    assert!(registry.snapshot(&actor).is_none());
}
