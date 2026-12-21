use crate::dispatch::dispatch;
use cccc_contracts::{Actor, DaemonRequest, Event, GroupState};
use cccc_core::context::ContextStore;
use cccc_core::{GroupStore, HomeLayout, IntakeHold, ledger};
use serde_json::{Value, json};
use std::collections::HashSet;

fn req(op: &str, args: Value) -> DaemonRequest {
    DaemonRequest {
        v: 1,
        op: op.into(),
        args: args.as_object().expect("args object").clone(),
    }
}

fn setup_group() -> (tempfile::TempDir, HomeLayout, String) {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("intake test", "").expect("group");
    store
        .mutate(&group.group_id, |doc| {
            let mut lead = Actor::new("lead");
            lead.enabled = true;
            let mut peer = Actor::new("peer");
            peer.enabled = true;
            doc.actors = vec![lead, peer];
            doc.state = GroupState::Active;
            doc.running = true;
            Ok(())
        })
        .expect("actors");
    (temp, home, group.group_id)
}

fn ledger_events(home: &HomeLayout, group_id: &str) -> Vec<Event> {
    let path = GroupStore::new(home.clone())
        .expect("store")
        .ledger_path(group_id)
        .expect("ledger path");
    ledger::read_all(&path).expect("read ledger")
}

/// Events that a held Group must not gain. Runtime events (delivery attempts
/// and their outcomes) are written by the daemon for work accepted before the
/// hold and may still land while it is closed, so they are not counted.
fn intake_events(home: &HomeLayout, group_id: &str) -> usize {
    ledger_events(home, group_id)
        .iter()
        .filter(|event| !event.kind.starts_with("runtime."))
        .count()
}

#[test]
fn older_group_yaml_without_intake_hold_loads_open() {
    let temp = tempfile::tempdir().expect("tempdir");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let group = store.create("legacy group", "").expect("group");
    let group_yaml = home.groups_dir().join(&group.group_id).join("group.yaml");
    let content = std::fs::read_to_string(&group_yaml).expect("read group.yaml");
    assert!(
        !content.contains("intake_hold"),
        "open group.yaml should omit intake_hold for backwards compatibility"
    );

    let reloaded = GroupStore::new(home)
        .expect("fresh store")
        .load(&group.group_id)
        .expect("load");
    assert_eq!(reloaded.v, 1);
    assert_eq!(reloaded.intake_hold, None);
    assert!(!reloaded.intake_closed());
}

#[test]
fn close_persists_across_reload_reports_in_show_and_open_clears() {
    let (_temp, home, group_id) = setup_group();

    let open_show = dispatch(&home, &req("group_show", json!({"group_id": group_id})));
    assert!(open_show.ok, "{open_show:?}");
    assert_eq!(open_show.result["group"]["intake_hold"], Value::Null);

    let closed = dispatch(
        &home,
        &req(
            "group_intake_close",
            json!({"group_id": group_id, "by": "user", "reason": "maintenance window"}),
        ),
    );
    assert!(closed.ok, "{closed:?}");
    let hold: IntakeHold =
        serde_json::from_value(closed.result["group"]["intake_hold"].clone()).expect("intake_hold");
    assert_eq!(hold.closed_by, "user");
    assert_eq!(hold.reason, "maintenance window");
    assert!(chrono::DateTime::parse_from_rfc3339(&hold.closed_at).is_ok());

    let reloaded = GroupStore::new(home.clone())
        .expect("fresh store")
        .load(&group_id)
        .expect("reload");
    assert_eq!(reloaded.intake_hold.as_ref(), Some(&hold));
    assert!(reloaded.intake_closed());

    let closed_show = dispatch(&home, &req("group_show", json!({"group_id": group_id})));
    assert!(closed_show.ok, "{closed_show:?}");
    assert_eq!(
        closed_show.result["group"]["intake_hold"]["closed_by"],
        "user"
    );
    assert_eq!(
        closed_show.result["group"]["intake_hold"]["reason"],
        "maintenance window"
    );

    let opened = dispatch(
        &home,
        &req(
            "group_intake_open",
            json!({"group_id": group_id, "by": "user"}),
        ),
    );
    assert!(opened.ok, "{opened:?}");
    assert_eq!(opened.result["group"]["intake_hold"], Value::Null);

    let reloaded_open = GroupStore::new(home)
        .expect("fresh store")
        .load(&group_id)
        .expect("reload");
    assert_eq!(reloaded_open.intake_hold, None);
    assert!(!reloaded_open.intake_closed());
}

#[test]
fn held_group_refuses_all_write_entry_points_without_ledger_or_wake() {
    let (temp, home, group_id) = setup_group();
    let src_store = GroupStore::new(home.clone()).expect("store");
    let src_group = src_store.create("sender group", "").expect("sender group");

    // Seed one message before closing intake so reply and message_deliver have a valid target.
    let seeded = dispatch(
        &home,
        &req(
            "send",
            json!({"group_id": group_id, "by": "user", "to": ["lead"], "text": "seed", "message_mode": "send"}),
        ),
    );
    assert!(seeded.ok, "{seeded:?}");
    let seed_event_id = seeded.result["event"]["id"]
        .as_str()
        .expect("seed event id")
        .to_owned();

    // Pause the group and close intake so we can verify neither state nor running flips.
    src_store
        .mutate(&group_id, |doc| {
            doc.state = GroupState::Paused;
            doc.running = false;
            for actor in &mut doc.actors {
                actor.enabled = false;
            }
            doc.automation = json!({
                "version": 1,
                "rules": [{
                    "id": "rule-1",
                    "enabled": true,
                    "trigger": {"kind": "interval", "seconds": 1},
                    "action": {"kind": "notify", "to": ["lead"], "title": "ping", "message": "hi"}
                }]
            })
            .as_object()
            .expect("automation object")
            .clone();
            Ok(())
        })
        .expect("pause group");

    let closed = dispatch(
        &home,
        &req(
            "group_intake_close",
            json!({"group_id": group_id, "by": "user", "reason": "freeze"}),
        ),
    );
    assert!(closed.ok, "{closed:?}");

    let before_target = intake_events(&home, &group_id);
    let before_source = intake_events(&home, &src_group.group_id);

    let file_path = temp.path().join("note.txt");
    std::fs::write(&file_path, b"hello").expect("write note");

    let cases = [
        (
            "send",
            json!({"group_id": group_id, "by": "user", "to": ["lead"], "text": "hi", "message_mode": "send"}),
        ),
        (
            "send_mail",
            json!({"group_id": group_id, "by": "user", "to": ["lead"], "text": "hi mail", "message_mode": "mail"}),
        ),
        (
            "reply",
            json!({"group_id": group_id, "by": "user", "reply_to": seed_event_id, "text": "re", "message_mode": "send"}),
        ),
        (
            "reply_mail",
            json!({"group_id": group_id, "by": "user", "reply_to": seed_event_id, "text": "re mail", "message_mode": "mail"}),
        ),
        (
            "send_files",
            json!({"group_id": group_id, "by": "user", "to": ["lead"], "text": "file", "paths": [file_path.to_string_lossy()]}),
        ),
        (
            "tracked_send",
            json!({"group_id": group_id, "by": "user", "to": ["lead"], "text": "tracked", "title": "Task"}),
        ),
        (
            "send_cross_group",
            json!({"group_id": src_group.group_id, "dst_group_id": group_id, "by": "user", "to": ["lead"], "text": "relay"}),
        ),
        (
            "message_deliver",
            json!({"group_id": group_id, "by": "user", "source_event_id": seed_event_id, "actor_ids": ["lead"]}),
        ),
        (
            "system_notify",
            json!({"group_id": group_id, "by": "system", "to": ["lead"], "title": "t", "message": "m"}),
        ),
        (
            "group_automation_run_now",
            json!({"group_id": group_id, "by": "user", "rule_id": "rule-1"}),
        ),
    ];

    for (label, args) in cases {
        let op = match label {
            "send_mail" => "send",
            "reply_mail" => "reply",
            other => other,
        };
        let response = dispatch(&home, &req(op, args));
        assert!(!response.ok, "{label} should be refused: {response:?}");
        let error = response.error.expect("error payload");
        assert_eq!(
            error.code, "group_intake_closed",
            "{label} returned wrong error code: {error:?}"
        );
        assert_eq!(
            error.details.get("retryable"),
            Some(&Value::Bool(true)),
            "{label} must mark retryable"
        );
    }

    // Core automation tick and idle mail notice produce no notifications or actions when held.
    let actors = HashSet::from(["lead".to_owned(), "peer".to_owned()]);
    let tick = cccc_core::automation::tick_group_with_idle_actors(
        &home, &group_id, true, &actors, &actors,
    )
    .expect("tick");
    assert!(tick.notifications.is_empty());
    assert!(tick.actions.is_empty());
    let mail_notice =
        cccc_core::automation::notify_idle_mail(&home, &group_id, &actors).expect("mail notice");
    assert!(mail_notice.notifications.is_empty());

    // Nothing appended to either ledger and no task created by tracked_send.
    assert_eq!(intake_events(&home, &group_id), before_target);
    assert_eq!(intake_events(&home, &src_group.group_id), before_source);
    let context = ContextStore::new(home.clone())
        .expect("context store")
        .load(&group_id)
        .expect("load context");
    assert!(context.tasks.is_empty());

    // Group remains paused, stopped, and actors disabled.
    let after = src_store.load(&group_id).expect("reload");
    assert_eq!(after.state, GroupState::Paused);
    assert!(!after.running);
    assert!(after.actors.iter().all(|actor| !actor.enabled));
}

#[tokio::test]
async fn held_group_refuses_connect_inbound_without_ledger() {
    use cccc_contracts::connect::{ConnectActor, ConnectPeerOperation};
    use cccc_contracts::connect_message::{ConnectGroupAddress, ConnectMessage};
    use cccc_core::connect_peer::PeerScope;

    let (_temp, state, peer, _server) = crate::connect_transport::tests::setup().await;
    let source = GroupStore::new(state.source.clone())
        .expect("store")
        .create("Source", "")
        .expect("source group");
    let target_store = GroupStore::new(state.target.clone()).expect("store");
    let target = target_store
        .create("Held target", "")
        .expect("target group");

    let closed = dispatch(
        &state.target,
        &req(
            "group_intake_close",
            json!({"group_id": target.group_id, "by": "user", "reason": "freeze"}),
        ),
    );
    assert!(closed.ok, "{closed:?}");
    let before = intake_events(&state.target, &target.group_id);

    let binding = cccc_core::connect_peer::binding(&state.source, &peer).expect("binding");
    let now = chrono::Utc::now();
    let user = ConnectActor {
        id: "user".into(),
        title: "User".into(),
        generation: String::new(),
        enabled: true,
        role: None,
    };
    let message = ConnectMessage {
        connection_id: None,
        delivery_id: uuid::Uuid::new_v4().to_string(),
        source_event_id: uuid::Uuid::new_v4().to_string(),
        account_origin: binding.account_origin,
        account_id: binding.account_id,
        source: ConnectGroupAddress {
            instance_id: binding.local.instance_id,
            device_id: binding.local.device_id,
            group_id: source.group_id.clone(),
            title: source.title,
        },
        target: ConnectGroupAddress {
            instance_id: peer.clone(),
            device_id: binding.remote.device_id,
            group_id: target.group_id.clone(),
            title: target.title,
        },
        sender: user.clone(),
        recipients: vec![user],
        text: "blocked inbound message".into(),
        format: "plain".into(),
        insight: None,
        message_mode: "send".into(),
        attachments: vec![],
        reply_to: None,
        created_at: now.to_rfc3339(),
        deliver_before: (now + chrono::Duration::seconds(60)).to_rfc3339(),
        reply_before: (now + chrono::Duration::days(1)).to_rfc3339(),
    };
    let scope = PeerScope::GroupPair {
        source_group_id: source.group_id.clone(),
        target_group_id: target.group_id.clone(),
    };
    let envelope = cccc_core::connect_peer::sign_request(
        &state.source,
        &peer,
        ConnectPeerOperation::Deliver {
            message: Box::new(message.clone()),
            blobs: vec![],
        },
    )
    .expect("proof");
    let request = req(
        "connect_peer_receive",
        json!({"group_id": target.group_id, "envelope": envelope}),
    );

    let err =
        super::connect_messages::deliver(&state.target, &request, &envelope, &scope, &message, &[])
            .expect_err("held group must refuse connect inbound delivery");
    assert_eq!(err.code, "group_intake_closed", "{err:?}");
    assert_eq!(
        err.details.get("retryable"),
        Some(&Value::Bool(true)),
        "connect inbound refusal must mark retryable"
    );
    assert_eq!(intake_events(&state.target, &target.group_id), before);
}

#[test]
fn held_group_refuses_voice_relay_record_without_ledger() {
    use cccc_contracts::codex_voice::relay::{VoiceRelayMember, VoiceRelayPrincipal};
    use cccc_core::{actors, connect_groups, voice_recording_lease};

    let (_temp, home, group_id) = setup_group();
    let group = GroupStore::new(home.clone())
        .expect("store")
        .load(&group_id)
        .expect("load group");
    let actor = group.actors.first().expect("lead actor");
    let member = VoiceRelayMember {
        id: actor.id.clone(),
        name: actor.id.clone(),
        generation: actors::generation_identity(actor),
    };
    let lease_id = voice_recording_lease::acquire_realtime_voice(
        &home,
        &VoiceRelayPrincipal::Local,
        "codex-voice:call-1",
        30,
    )
    .expect("lease")["lease_id"]
        .as_str()
        .expect("lease_id")
        .to_owned();

    let closed = dispatch(
        &home,
        &req(
            "group_intake_close",
            json!({"group_id": group_id, "by": "user", "reason": "freeze"}),
        ),
    );
    assert!(closed.ok, "{closed:?}");
    let before = intake_events(&home, &group_id);

    let response = dispatch(
        &home,
        &req(
            "voice_relay_record",
            json!({
                "group_id": group_id,
                "call_generation": "call-1",
                "lease_id": lease_id,
                "group_generation": connect_groups::generation(&group),
                "scope_key": group.active_scope_key,
                "target_revision": 1,
                "proposal_id": "proposal-1",
                "targets": [{"member": member, "text": "blocked voice relay"}]
            }),
        ),
    );
    assert!(
        !response.ok,
        "voice_relay_record should be refused: {response:?}"
    );
    let error = response.error.expect("error payload");
    assert_eq!(error.code, "group_intake_closed", "{error:?}");
    assert_eq!(
        error.details.get("retryable"),
        Some(&Value::Bool(true)),
        "voice_relay_record refusal must mark retryable"
    );
    assert_eq!(intake_events(&home, &group_id), before);
}
