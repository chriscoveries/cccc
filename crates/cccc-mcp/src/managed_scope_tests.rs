use cccc_core::owned_mcp::{CASE_MCP_PROFILE_KEY, CaseMcpProfile, ManagedAuthorization};
use cccc_core::{GroupDoc, GroupStore, HomeLayout};
use serde_json::{Value, json};

#[test]
fn legacy_owner_fallback_is_bound_to_a_current_non_case_actor() {
    let temp = tempfile::tempdir().expect("temporary home");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("Groups");
    let mut group = store.create("Legacy owner fixture", "").expect("Group");
    let actor = cccc_contracts::Actor::new("legacy-peer");
    cccc_core::actors::add(&mut group, actor.clone()).expect("Actor");
    store.save(&group).expect("save Group");
    let binding = cccc_core::owned_mcp::binding_file(&home, &group, &actor.id, &actor.created_at)
        .expect("host binding path");

    let authorization = crate::legacy_non_case_authorization_for_identity(
        &home,
        binding.as_os_str(),
        &group.group_id,
        &actor.id,
    )
    .expect("legacy owner keeps ordinary actor context");
    assert_eq!(authorization.case_profile, None);
    assert_eq!(authorization.group_id, group.group_id);
    assert_eq!(authorization.actor_id, actor.id);

    group = store
        .update_mcp_case_profile(&group.group_id, Some(CaseMcpProfile::INBOX_REPLY_V1))
        .expect("enroll case profile");
    let case_binding =
        cccc_core::owned_mcp::binding_file(&home, &group, &actor.id, &actor.created_at)
            .expect("case binding path");
    assert!(
        crate::legacy_non_case_authorization_for_identity(
            &home,
            case_binding.as_os_str(),
            &group.group_id,
            &actor.id,
        )
        .is_err()
    );
}

fn authorization(group: &GroupDoc, actor_id: &str) -> ManagedAuthorization {
    let actor = group
        .actors
        .iter()
        .find(|actor| actor.id == actor_id)
        .expect("Actor fixture");
    ManagedAuthorization {
        group_id: group.group_id.clone(),
        group_generation: group.generation.clone(),
        actor_id: actor.id.clone(),
        actor_created_at: actor.created_at.clone(),
        case_profile: Some(CaseMcpProfile::InboxReplyV1),
    }
}

async fn managed_call(
    home: &HomeLayout,
    authorization: &ManagedAuthorization,
    id: u64,
    tool: &str,
    arguments: Value,
) -> Value {
    let client = cccc_client::DaemonClient::new(home.clone());
    crate::handle(
        home,
        &client,
        &json!({
            "jsonrpc":"2.0",
            "id":id,
            "method":"tools/call",
            "params":{"name":tool,"arguments":arguments}
        }),
        Some(crate::RequestContext {
            group_id: &authorization.group_id,
            actor_id: &authorization.actor_id,
            native_binding: None,
            binding: None,
            managed: Some(authorization),
        }),
    )
    .await
}

async fn managed_catalog(home: &HomeLayout, authorization: &ManagedAuthorization) -> Value {
    let client = cccc_client::DaemonClient::new(home.clone());
    crate::handle(
        home,
        &client,
        &json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
        Some(crate::RequestContext {
            group_id: &authorization.group_id,
            actor_id: &authorization.actor_id,
            native_binding: None,
            binding: None,
            managed: Some(authorization),
        }),
    )
    .await
}

#[tokio::test]
async fn case_profile_allows_bound_inbox_and_local_reply_and_rejects_escape_requests() {
    if crate::lib_tests::isolate_embedded_daemon_test(concat!(
        module_path!(),
        "::",
        "case_profile_allows_bound_inbox_and_local_reply_and_rejects_escape_requests"
    )) {
        return;
    }
    let temp = tempfile::tempdir().expect("temporary home");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("Groups");
    let mut group = store.create("Case scope fixture", "").expect("case Group");
    cccc_core::actors::add(&mut group, cccc_contracts::Actor::new("case-lead")).expect("foreman");
    cccc_core::actors::add(&mut group, cccc_contracts::Actor::new("case-peer")).expect("peer");
    group.extra.insert(
        CASE_MCP_PROFILE_KEY.into(),
        json!(CaseMcpProfile::INBOX_REPLY_V1),
    );
    store.save(&group).expect("save case Group");
    let mut other_group = store
        .create("Other scope fixture", "")
        .expect("other Group");
    cccc_core::actors::add(&mut other_group, cccc_contracts::Actor::new("other-peer"))
        .expect("other peer");
    store.save(&other_group).expect("save other Group");

    let unbound = crate::handle_request_for_actor(
        &home,
        &json!({"jsonrpc":"2.0","id":90,"method":"tools/list"}),
        &group.group_id,
        "case-peer",
    )
    .await;
    assert_eq!(unbound["error"]["code"], -32001, "{unbound}");
    assert!(
        unbound["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("requires an active session-owner binding"))
    );

    let mut local_target = cccc_contracts::Event::new("chat.message", &group.group_id);
    local_target.by = "user".into();
    local_target.data = json!({
        "to":["case-peer"],
        "message_mode":"mail",
        "text":"Local case request"
    })
    .as_object()
    .expect("target data")
    .clone();
    let local_target_id = local_target.id.clone();
    cccc_core::ledger::append(
        &store.ledger_path(&group.group_id).expect("case ledger"),
        &local_target,
    )
    .expect("append local target");

    let mut foreign_target = cccc_contracts::Event::new("chat.message", &other_group.group_id);
    foreign_target.by = "user".into();
    foreign_target.data = json!({
        "to":["other-peer"],
        "message_mode":"mail",
        "text":"Foreign fixture"
    })
    .as_object()
    .expect("foreign target data")
    .clone();
    let foreign_target_id = foreign_target.id.clone();
    cccc_core::ledger::append(
        &store
            .ledger_path(&other_group.group_id)
            .expect("other ledger"),
        &foreign_target,
    )
    .expect("append foreign target");

    let mut connect_target = cccc_contracts::Event::new("chat.message", &group.group_id);
    connect_target.by = "user".into();
    connect_target.data = json!({
        "to":["case-peer"],
        "message_mode":"mail",
        "connect_message":{"id":"fixture"},
        "text":"Connect fixture"
    })
    .as_object()
    .expect("Connect target data")
    .clone();
    let connect_target_id = connect_target.id.clone();
    cccc_core::ledger::append(
        &store.ledger_path(&group.group_id).expect("case ledger"),
        &connect_target,
    )
    .expect("append Connect fixture");

    let daemon_home = home.clone();
    let daemon = tokio::spawn(async move { cccc_daemon::run(daemon_home).await });
    let client = cccc_client::DaemonClient::new(home.clone());
    let mut ready = false;
    for _ in 0..100 {
        if client
            .call(&cccc_contracts::DaemonRequest {
                v: 1,
                op: "group_list".into(),
                args: Default::default(),
            })
            .await
            .is_ok()
        {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(ready, "daemon did not start");

    let lead_auth = authorization(&group, "case-lead");
    let peer_auth = authorization(&group, "case-peer");
    for auth in [&lead_auth, &peer_auth] {
        let catalog = managed_catalog(&home, auth).await;
        let names = catalog["result"]["tools"]
            .as_array()
            .expect("tools list")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(names, ["cccc_inbox_read", "cccc_message_reply"].into());
    }

    let inbox = managed_call(&home, &peer_auth, 2, "cccc_inbox_read", json!({})).await;
    assert_ne!(inbox["result"]["isError"], true, "{inbox}");
    let visible_messages = inbox["result"]["structuredContent"]["messages"]
        .as_array()
        .expect("case inbox message list");
    assert_eq!(
        visible_messages.len(),
        1,
        "Connect events stay out of case MCP"
    );
    assert_eq!(visible_messages[0]["id"], local_target_id);
    assert_eq!(
        inbox["result"]["structuredContent"]["cursor"]["event_id"],
        cccc_core::inbox::cursor(&home, &group.group_id, "case-peer")
            .expect("read case cursor")
            .expect("consumed inbox cursor")
    );

    let reply = managed_call(
        &home,
        &peer_auth,
        3,
        "cccc_message_reply",
        json!({
            "event_id":local_target_id,
            "text":"Local reply",
            "insight":"A local response"
        }),
    )
    .await;
    assert_ne!(reply["result"]["isError"], true, "{reply}");
    assert_eq!(
        reply["result"]["structuredContent"]["event"]["group_id"],
        group.group_id
    );
    assert_eq!(
        reply["result"]["structuredContent"]["event"]["data"]["to"],
        json!(["user"])
    );

    let outside_group = managed_call(
        &home,
        &peer_auth,
        4,
        "cccc_inbox_read",
        json!({"group_id":other_group.group_id,"actor_id":"other-peer"}),
    )
    .await;
    assert_eq!(outside_group["result"]["isError"], true, "{outside_group}");
    assert!(
        outside_group["result"]["structuredContent"]["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("cannot change its bound group_id"))
    );

    for (id, event_id) in [(5, foreign_target_id), (6, connect_target_id)] {
        let denied = managed_call(
            &home,
            &peer_auth,
            id,
            "cccc_message_reply",
            json!({"event_id":event_id,"text":"Must be denied"}),
        )
        .await;
        assert_eq!(denied["result"]["isError"], true, "{denied}");
    }

    let send = managed_call(
        &home,
        &peer_auth,
        7,
        "cccc_message_send",
        json!({"group_id":other_group.group_id,"text":"Outside policy"}),
    )
    .await;
    assert_eq!(send["result"]["isError"], true, "{send}");
    assert!(
        send["result"]["structuredContent"]["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("outside the enrolled managed MCP role scope"))
    );

    daemon.abort();
    let _ = daemon.await;
}
