//! Check the actor-facing MCP route before any Code Mode cell can start.
use cccc_contracts::{Actor, ActorRuntime, DaemonRequest};
use cccc_core::{GroupStore, HomeLayout};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn web_model_code_exec_is_refused_before_a_cell_starts() {
    let temp = tempfile::tempdir().expect("fixture");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    home.initialize().expect("initialize");
    let store = GroupStore::new(home.clone()).expect("store");
    let mut group = store.create("code lifecycle", "").expect("group");
    let mut actor = Actor::new("web");
    actor.runtime = ActorRuntime::WebModel;
    actor.normalize_runtime_constraints();
    cccc_core::actors::add(&mut group, actor).expect("actor");
    store.save(&group).expect("save");

    let response = cccc_mcp::handle_request_for_actor(
        &home,
        &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name":"cccc_code_exec","arguments":{"source":"text('web code must not start')"}
        }}),
        &group.group_id,
        "web",
    )
    .await;
    let result = &response["result"];
    assert_eq!(result["isError"], true, "{response}");
    assert_eq!(
        result["structuredContent"]["error"]["message"],
        "cccc_code_exec is not available to Web Model actors"
    );
    assert!(result["structuredContent"]["cell_id"].is_null());
}

#[tokio::test]
async fn native_code_exec_is_refused_by_the_engine_owner_check() {
    let temp = tempfile::tempdir().expect("fixture");
    let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
    home.initialize().expect("initialize");
    let root = temp.path().join("project");
    std::fs::create_dir(&root).expect("workspace");
    let store = GroupStore::new(home.clone()).expect("store");
    let mut group = store.create("code owner", "").expect("group");
    let mut actor = Actor::new("native");
    actor.runtime = ActorRuntime::Custom;
    cccc_core::actors::add(&mut group, actor).expect("actor");
    store.save(&group).expect("save");
    cccc_core::group_scope::attach(
        &store,
        &group.group_id,
        cccc_core::Scope {
            scope_key: "project".into(),
            url: root.to_string_lossy().into_owned(),
            label: "project".into(),
            git_remote: String::new(),
        },
    )
    .expect("scope");

    let daemon_home = home.clone();
    let daemon = tokio::spawn(async move { cccc_daemon::run(daemon_home).await });
    let client = cccc_client::DaemonClient::new(home.clone());
    let ping = DaemonRequest {
        v: 1,
        op: "ping".into(),
        args: Default::default(),
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.call(&ping).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("daemon ready");
    let response = cccc_mcp::handle_request_for_actor(
        &home,
        &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name":"cccc_code_exec","arguments":{"source":"text('native code must not start')"}
        }}),
        &group.group_id,
        "native",
    )
    .await;
    cccc_mcp::shutdown(&home).await;
    daemon.abort();
    let _ = daemon.await;

    let result = &response["result"];
    assert_eq!(result["isError"], true, "{response}");
    assert_eq!(
        result["structuredContent"]["error"]["code"], "invalid_actor_runtime",
        "{response}"
    );
    assert!(result["structuredContent"]["cell_id"].is_null());
}

cccc_daemon::session_owner_test_entry!();
