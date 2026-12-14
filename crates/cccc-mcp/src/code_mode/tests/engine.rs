use super::{NATIVE_ENGINE_FIXTURE, Owner, node_available};
use crate::code_mode;
use base64::Engine;
use cccc_client::DaemonClient;
use cccc_contracts::{Actor, ActorRuntime, DaemonRequest};
use cccc_core::{GroupStore, HomeLayout, capabilities::CapabilityStore};
use serde_json::{Map, Value, json};
use std::path::PathBuf;
use std::time::Duration;

#[path = "../../../tests/fixtures/media.rs"]
mod media;

struct NativeEngine {
    _temp: tempfile::TempDir,
    home: HomeLayout,
    root: PathBuf,
    owner: Owner,
    client: DaemonClient,
    daemon: tokio::task::JoinHandle<()>,
}

impl NativeEngine {
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("fixture");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        home.initialize().expect("initialize");
        let root = temp.path().join("project");
        std::fs::create_dir(&root).expect("workspace");
        let store = GroupStore::new(home.clone()).expect("store");
        let mut group = store.create("code engine", "").expect("group");
        let mut actor = Actor::new("native");
        actor.runtime = ActorRuntime::Custom;
        let actor = cccc_core::actors::add(&mut group, actor).expect("actor");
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
        let owner = Owner {
            home: home.root().into(),
            group_id: group.group_id,
            actor_id: actor.id.clone(),
            generation: cccc_core::actors::generation_identity(&actor),
            binding: None,
        };
        let daemon_home = home.clone();
        let daemon = tokio::spawn(async move {
            cccc_daemon::run(daemon_home).await.expect("run daemon");
        });
        let client = DaemonClient::new(home.clone());
        tokio::time::timeout(Duration::from_secs(5), async {
            while client
                .call(&DaemonRequest {
                    v: 1,
                    op: "ping".into(),
                    args: Default::default(),
                })
                .await
                .is_err()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("ready");
        Self {
            _temp: temp,
            home,
            root,
            owner,
            client,
            daemon,
        }
    }

    fn args(&self, args: Value) -> Map<String, Value> {
        let mut args = args.as_object().expect("engine arguments").clone();
        args.insert("group_id".into(), json!(self.owner.group_id));
        args.insert("by".into(), json!(self.owner.actor_id));
        args
    }

    async fn start(&self, args: Value) -> Value {
        let args = self.args(args);
        NATIVE_ENGINE_FIXTURE
            .scope(
                self.owner.clone(),
                code_mode::start(&self.home, &self.client, &self.root, &args),
            )
            .await
            .expect("start cell")
    }

    async fn wait(&self, args: Value) -> Value {
        let args = self.args(args);
        NATIVE_ENGINE_FIXTURE
            .scope(
                self.owner.clone(),
                code_mode::wait(&self.home, &self.client, &args),
            )
            .await
            .expect("wait for cell")
    }
}

impl Drop for NativeEngine {
    fn drop(&mut self) {
        self.daemon.abort();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn nested_commands_survive_poll_deadlines_and_cancel_only_with_the_cell() {
    if crate::lib_tests::isolate_embedded_daemon_test(concat!(
        module_path!(),
        "::nested_commands_survive_poll_deadlines_and_cancel_only_with_the_cell"
    )) || !node_available().await
    {
        return;
    }
    let fixture = std::sync::Arc::new(NativeEngine::new().await);
    let capabilities = CapabilityStore::new(fixture.home.clone());
    let pack = capabilities
        .import_record(json!({
            "id":"pack:fixture-shell","kind":"pack","name":"Fixture Shell","tool_names":["cccc_shell"]
        }))
        .expect("fixture tool catalog");
    capabilities
        .enable_and_unhide_for(
            &pack.id,
            &fixture.owner.group_id,
            &fixture.owner.actor_id,
            "actor",
            3600,
        )
        .expect("enable fixture shell");

    let source = "text(await tools.cccc_shell({command:\"sh -c 'printf x >> calls; sleep 2; printf result; printf finished > finished'\"}));";
    let result = tokio::time::timeout(
        Duration::from_millis(900),
        fixture.start(json!({"source":source,"yield_time_ms":100})),
    )
    .await
    .expect("nested execution must not block initial yield");
    assert_eq!(result["status"], "running", "{result}");
    let id = result["cell_id"].as_str().expect("cell");
    for _ in 0..30 {
        if fixture.root.join("calls").exists() {
            break;
        }
        fixture.wait(json!({"cell_id":id,"yield_time_ms":50})).await;
    }
    assert!(fixture.root.join("calls").exists());
    let poll_fixture = fixture.clone();
    let poll_id = id.to_owned();
    let poll = tokio::spawn(async move {
        poll_fixture
            .wait(json!({"cell_id":poll_id,"yield_time_ms":10000}))
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let other = tokio::time::timeout(
        Duration::from_millis(500),
        fixture.wait(json!({"cell_id":id,"yield_time_ms":30})),
    )
    .await
    .expect("a second poll has its own deadline");
    assert_eq!(other["status"], "running");
    poll.abort();
    let _ = poll.await;
    tokio::time::timeout(Duration::from_secs(4), async {
        while !fixture.root.join("finished").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("background command finishes with no poller");
    let result = fixture
        .wait(json!({"cell_id":id,"yield_time_ms":10000}))
        .await;
    assert_eq!(result["status"], "completed", "{result}");
    assert!(
        result["output"]
            .as_str()
            .expect("output")
            .contains("result")
    );
    assert_eq!(
        std::fs::read(fixture.root.join("calls")).expect("once"),
        b"x"
    );
    let missing = fixture.wait(json!({"cell_id":id})).await;
    assert_eq!(missing["status"], "missing");

    for shutdown in [false, true] {
        let prefix = if shutdown { "shutdown" } else { "terminate" };
        let command = format!(
            "sh -c 'printf started > {prefix}.started; sleep 1; printf leaked > {prefix}.leaked'"
        );
        let source = format!(
            "text(await tools.cccc_shell({}));",
            json!({"command":command})
        );
        let running = fixture
            .start(json!({"source":source,"yield_time_ms":50}))
            .await;
        let id = running["cell_id"].as_str().expect("cell");
        for _ in 0..20 {
            if fixture.root.join(format!("{prefix}.started")).exists() {
                break;
            }
            fixture.wait(json!({"cell_id":id,"yield_time_ms":20})).await;
        }
        assert!(
            fixture.root.join(format!("{prefix}.started")).exists(),
            "{running}"
        );
        if shutdown {
            code_mode::shutdown(&fixture.home).await;
        } else {
            let stopped = fixture.wait(json!({"cell_id":id,"terminate":true})).await;
            assert_eq!(stopped["status"], "terminated");
        }
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            !fixture.root.join(format!("{prefix}.leaked")).exists(),
            "owned nested process must stop"
        );
    }
    code_mode::shutdown(&fixture.home).await;
}

#[tokio::test]
async fn native_media_survives_the_text_budget_and_is_not_replayed() {
    if crate::lib_tests::isolate_embedded_daemon_test(concat!(
        module_path!(),
        "::native_media_survives_the_text_budget_and_is_not_replayed"
    )) || !node_available().await
    {
        return;
    }
    let fixture = NativeEngine::new().await;
    let no_fixture_owner = code_mode::resolve_owner(&fixture.home, &fixture.args(json!({})));
    assert!(
        no_fixture_owner
            .expect_err("ordinary native owners cannot invoke Code Mode")
            .starts_with("invalid_actor_runtime:")
    );
    for (path, bytes, mime) in media::write_files(&fixture.root) {
        let expected = base64::engine::general_purpose::STANDARD.encode(bytes);
        let first = code_mode::tool_result(
            fixture
                .start(json!({
                    "source":format!("const file = await tools.cccc_file({{action:'read',path:'{path}'}}); text(file); await yield_control(); text('after media');"),
                    "yield_time_ms":5000,"max_output_tokens":1
                }))
                .await,
        );
        assert_eq!(first["structuredContent"]["status"], "running", "{first}");
        let item = &first["content"][1];
        if mime == "image/png" {
            assert_eq!(item["data"], expected, "{first}");
            assert_eq!(item["mimeType"], mime);
        } else {
            assert_eq!(item["resource"]["blob"], expected, "{first}");
            assert_eq!(item["resource"]["mimeType"], mime);
        }
        assert!(!first["structuredContent"].to_string().contains(&expected));
        let next = code_mode::tool_result(
            fixture
                .wait(json!({"cell_id":first["structuredContent"]["cell_id"],"yield_time_ms":5000}))
                .await,
        );
        assert_eq!(next["structuredContent"]["status"], "completed", "{next}");
        assert_eq!(next["content"].as_array().expect("content").len(), 1);
        assert_eq!(next["structuredContent"]["output"], "after media");
    }
    code_mode::shutdown(&fixture.home).await;
}
