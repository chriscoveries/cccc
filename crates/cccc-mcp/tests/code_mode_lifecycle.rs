//! Check the actor-facing MCP route before any Code Mode cell can start.
use cccc_contracts::{Actor, ActorRuntime};
use cccc_core::{GroupStore, HomeLayout};
use serde_json::json;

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
