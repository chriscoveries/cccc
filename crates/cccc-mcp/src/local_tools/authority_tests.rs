//! Local authority fences using real daemon handlers and a delayed IPC reply.
use cccc_client::DaemonClient;
use cccc_contracts::{Actor, ActorRuntime, DaemonRequest, GroupState};
use cccc_core::{GroupStore, HomeLayout, web_model_connectors as bindings};
use serde_json::{Map, Value, json};
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;

pub(crate) struct Fixture {
    _temp: tempfile::TempDir,
    pub(crate) home: HomeLayout,
    pub(crate) root: PathBuf,
    pub(crate) group_id: String,
    pub(crate) actor_id: String,
    pub(crate) binding: Value,
}

impl Fixture {
    pub(crate) fn new() -> Self {
        let temp = tempfile::tempdir().expect("fixture");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let root = temp.path().join("project");
        std::fs::create_dir(&root).expect("project");
        std::fs::write(root.join("private.txt"), "retired-task-content").expect("file");
        let store = GroupStore::new(home.clone()).expect("store");
        let mut group = store.create("Dots local authority", "").expect("group");
        let mut actor = Actor::new("dots");
        actor.runtime = ActorRuntime::ChatgptDots;
        actor.enabled = true;
        cccc_core::actors::add(&mut group, actor).expect("actor");
        group.running = true;
        group.state = GroupState::Active;
        group.scopes.push(cccc_core::group::Scope {
            scope_key: "project".into(),
            url: root.to_string_lossy().into_owned(),
            label: String::new(),
            git_remote: String::new(),
        });
        group.active_scope_key = "project".into();
        group.extra.insert(
            "runtime_states".into(),
            json!({"dots":{"active_turn_id":"turn-one","active_event_ids":["source-one"]}}),
        );
        store.save(&group).expect("save");
        let configured = bindings::configure(&home).expect("configure");
        let id = configured["connector"]["connector_id"]
            .as_str()
            .expect("id");
        let bound = bindings::bind_dots(
            &home,
            id,
            &group.group_id,
            "dots",
            &group.actors[0].generation,
        )
        .expect("bind");
        bindings::dots_update(&home, id, |connector| {
            connector["dots"]["wake"] = json!({"event_id":"wake-one","state":"claimed"});
            connector["dots"]["execution"] = json!({"epoch":connector["dots"]["epoch"],
                "event_id":"wake-one","turn_id":"turn-one","event_ids":["source-one"],"state":"active"});
            Ok(())
        })
        .expect("execution");
        let connector = bindings::load(&home).expect("load").remove(0);
        let token = bindings::dots_wake_token(&connector, &bound, "wake-one").expect("token");
        let binding = bindings::dots_binding_for_token(&connector, &token, "cccc_file")
            .expect("execution binding");
        bindings::validate_binding(&home, &binding).expect("current authority");
        Self {
            _temp: temp,
            home,
            root,
            group_id: group.group_id,
            actor_id: "dots".into(),
            binding,
        }
    }

    pub(crate) fn args(&self, extra: Value) -> Map<String, Value> {
        let mut args = extra.as_object().expect("args").clone();
        args.insert("group_id".into(), json!(self.group_id));
        args.insert("by".into(), json!(self.actor_id));
        args.insert("_cccc_web_binding".into(), self.binding.clone());
        args
    }

    pub(crate) fn stop(&self) {
        let response = cccc_daemon::handle_request(
            &self.home,
            &DaemonRequest {
                v: 1,
                op: "actor_stop".into(),
                args: json!({"group_id":self.group_id,"actor_id":self.actor_id,"by":"user"})
                    .as_object()
                    .expect("args")
                    .clone(),
            },
        );
        assert!(response.ok, "owned Actor Stop must succeed");
        assert!(
            bindings::validate_binding(&self.home, &self.binding).is_err(),
            "Stop must retire the captured task authority"
        );
    }
}

struct ReplyGate {
    client: DaemonClient,
    observed: oneshot::Receiver<DaemonRequest>,
    release: oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
}

async fn reply_gate(fixture: &Fixture, expected_op: &'static str) -> ReplyGate {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let paths = cccc_daemon::DaemonPaths::new(fixture.home.clone());
    cccc_core::fs::write_json(&paths.address, &json!({"v":1,"transport":"tcp","path":"",
        "host":"127.0.0.1","port":listener.local_addr().expect("address").port(),
        "pid":std::process::id(),"version":env!("CARGO_PKG_VERSION"),"ts":cccc_contracts::utc_now()}))
        .expect("IPC address");
    let home = fixture.home.clone();
    let (observed_tx, observed) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.expect("request");
        let request: DaemonRequest = serde_json::from_str(&line).expect("JSON request");
        assert_eq!(request.op, expected_op, "expected the preparation read");
        // Prepare a valid canonical response before Stop. Delaying only its
        // transmission models revocation after the daemon read has finished.
        let response = cccc_daemon::handle_request(&home, &request);
        assert!(response.ok, "owned preparation read must succeed");
        observed_tx.send(request).expect("observe request");
        release_rx.await.expect("release response");
        let mut payload = serde_json::to_vec(&response).expect("JSON response");
        payload.push(b'\n');
        stream
            .get_mut()
            .write_all(&payload)
            .await
            .expect("response");
    });
    ReplyGate {
        client: DaemonClient::new(fixture.home.clone()),
        observed,
        release,
        server,
    }
}

#[tokio::test]
async fn web_model_receipts_keep_the_result_but_require_current_authority_for_mail() {
    use cccc_contracts::Event;

    enum Change {
        None,
        ReplaceActor,
        EndTurn,
    }

    for (tool, op, args) in [
        (
            "cccc_message_send",
            "send",
            json!({"to":["user"],"text":"Ready"}),
        ),
        (
            "cccc_task",
            "context_sync",
            json!({"action":"create","title":"Review","waiting_on":"external","status":"active"}),
        ),
    ] {
        for change in [Change::None, Change::ReplaceActor, Change::EndTurn] {
            let f = Fixture::new();
            let ReplyGate {
                observed,
                release,
                server,
                ..
            } = reply_gate(&f, op).await;
            let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":tool,"arguments":args}});
            let invoke = crate::handle_request_for_binding(&f.home, &request, &f.binding);
            let finish = async {
                let sent = observed.await.expect("daemon completed the operation");
                assert_eq!(sent.args["by"], f.actor_id);
                assert_eq!(sent.args.get("_cccc_web_binding"), Some(&f.binding));
                let store = GroupStore::new(f.home.clone()).expect("store");
                let mut group = store.load(&f.group_id).expect("group");
                let path = store.ledger_path(&f.group_id).expect("ledger");
                match change {
                    Change::None => {}
                    Change::ReplaceActor => {
                        group.actors[0].generation = "new-member".into();
                        store.save(&group).expect("replace member");
                        let mut added = Event::new("actor.add", &f.group_id);
                        added.data.insert("actor".into(), json!(group.actors[0]));
                        cccc_core::ledger::append(&path, &added).expect("registration boundary");
                    }
                    Change::EndTurn => {
                        group.extra.get_mut("runtime_states").expect("runtime")["dots"]["active_turn_id"] =
                            Value::Null;
                        store.save(&group).expect("end turn");
                    }
                }
                let mut mail = Event::new("chat.message", &f.group_id);
                mail.by = "user".into();
                mail.data = json!({"text":"For the current reader","to":[f.actor_id],"message_mode":"mail"})
                    .as_object().expect("mail").clone();
                cccc_core::ledger::append(&path, &mail).expect("append");
                let pending =
                    cccc_core::inbox::tool_mail_pending_summary(&f.home, &group, &f.actor_id)
                        .expect("summary")
                        .expect("unread mail");
                assert_eq!(pending["count"], 1);
                release.send(()).expect("return the committed result");
            };
            let (reply, ()) = tokio::time::timeout(std::time::Duration::from_secs(8), async {
                tokio::join!(invoke, finish)
            })
            .await
            .expect("bounded reply");
            server.await.expect("daemon");
            let result = &reply["result"];
            assert!(reply.get("error").is_none() && result["isError"] != true);
            let payload = &result["structuredContent"];
            match op {
                "send" => assert!(payload["event"]["id"].is_string()),
                _ => assert_eq!(
                    payload["task_revisions"]
                        .as_object()
                        .expect("task revisions")
                        .len(),
                    1
                ),
            }
            let text: Value =
                serde_json::from_str(result["content"][0]["text"].as_str().expect("text"))
                    .expect("receipt");
            assert_eq!(&text, payload);
            if matches!(change, Change::None) {
                assert_eq!(payload["mail_pending"]["count"], 1);
                assert_eq!(payload["mail_pending"]["action"], "cccc_inbox_read()");
            } else {
                assert!(payload.get("mail_pending").is_none());
            }
        }
    }
}

const PUBLIC_CONTENT: &str = "public-fixture-content";

fn run_with_public_root(test: &str) -> bool {
    const MARKER: &str = "CCCC_TEST_DOTS_PUBLIC_ROOT_CHILD";
    if std::env::var(MARKER).as_deref() == Ok(test) {
        return false;
    }
    let public = tempfile::tempdir().expect("public root");
    std::fs::write(public.path().join("public.txt"), PUBLIC_CONTENT).expect("public file");
    // Set the root in a child to avoid changing other tests' environment.
    let name = format!("local_tools::authority_tests::{test}");
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", &name, "--nocapture"])
        .env(MARKER, test)
        .env(super::WEB_MODEL_FILE_ROOT_ENV, public.path())
        .output()
        .expect("run public-root fixture");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success()
            && stdout
                .lines()
                .any(|line| line.starts_with("test result: ok. 1 passed;")),
        "{stdout}\n{stderr}"
    );
    true
}

fn local_reads() -> [(&'static str, Value, &'static str); 2] {
    [
        (
            "cccc_repo",
            json!({"action":"read","path":"private.txt"}),
            "retired-task-content",
        ),
        ("cccc_file", json!({"path":"public.txt"}), PUBLIC_CONTENT),
    ]
}

async fn delayed_scope_call(
    fixture: &Fixture,
    name: &str,
    args: Value,
    stop: bool,
) -> (Result<Value, crate::ToolCallError>, DaemonRequest) {
    let ReplyGate {
        client,
        observed,
        release,
        server,
    } = reply_gate(fixture, "group_show").await;
    let call = crate::router::call_with_context(
        &fixture.home,
        &client,
        name,
        args.as_object().expect("args").clone(),
        Some(crate::RequestContext {
            native_binding: None,
            binding: Some(&fixture.binding),
            group_id: &fixture.group_id,
            actor_id: &fixture.actor_id,
        }),
        false,
    );
    let revoke = async {
        let request = observed.await.expect("scope read reached");
        if stop {
            fixture.stop();
        }
        release.send(()).expect("release");
        request
    };
    let (result, request) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(call, revoke)
    })
    .await
    .expect("bounded local call");
    server.await.expect("server");
    (result, request)
}

#[tokio::test]
async fn dots_local_tools_reject_retired_authority_after_scope_reply() {
    if run_with_public_root("dots_local_tools_reject_retired_authority_after_scope_reply") {
        return;
    }
    for (name, args, _) in local_reads() {
        let fixture = Fixture::new();
        let (result, request) = delayed_scope_call(&fixture, name, args, true).await;
        let error = result.expect_err("retired authority must refuse the read");
        assert_eq!(error.code, "permission_denied", "{name}: {error:?}");
        assert!(
            error.message.contains("captured Web Model authority"),
            "{name}: {error:?}"
        );
        assert_eq!(request.args.get("by"), Some(&json!(fixture.actor_id)));
        assert_eq!(
            request.args.get("_cccc_web_binding"),
            Some(&fixture.binding)
        );
        assert_eq!(request.args.get("group_id"), Some(&json!(fixture.group_id)));
    }
}

#[tokio::test]
async fn dots_local_tools_preserve_valid_authority_and_forward_scope_identity() {
    if run_with_public_root("dots_local_tools_preserve_valid_authority_and_forward_scope_identity")
    {
        return;
    }
    for (name, args, content) in local_reads() {
        let fixture = Fixture::new();
        let (result, request) = delayed_scope_call(&fixture, name, args, false).await;
        let result = result.expect("current authority must allow the read");
        assert!(
            result.to_string().contains(content),
            "{name} must return its file: {result}"
        );
        assert!(
            request.args.get("by") == Some(&json!(fixture.actor_id)),
            "scope must preserve caller"
        );
        assert!(
            request.args.get("_cccc_web_binding") == Some(&fixture.binding),
            "scope must preserve captured task authority"
        );
        assert!(
            request.args.get("group_id") == Some(&json!(fixture.group_id)),
            "scope must preserve Group"
        );
    }
}

#[test]
fn dots_file_worker_rechecks_authority_when_dequeued() {
    use std::future::Future;
    use std::task::Poll;

    if run_with_public_root("dots_file_worker_rechecks_authority_when_dequeued") {
        return;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .expect("owned single-worker runtime");
    runtime.block_on(async {
        let fixture = Fixture::new();
        let ReplyGate {
            client,
            observed,
            release,
            server,
        } = reply_gate(&fixture, "group_show").await;
        let args = fixture.args(json!({"path":"public.txt"}));
        let scope = super::scope(&client, &args);
        let send_scope = async {
            observed.await.expect("scope read reached");
            release.send(()).expect("release scope");
        };
        let (root, ()) = tokio::join!(scope, send_scope);
        let root = root.expect("current scope");
        server.await.expect("scope server");
        super::revalidate(&fixture.home, &args).expect("current post-scope authority");

        let (occupied_tx, occupied_rx) = oneshot::channel();
        let (release_worker, worker_gate) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            occupied_tx.send(()).expect("worker occupied");
            // Dropping the sender on a failed assertion also releases this
            // owned worker, so runtime cleanup never waits on a leaked gate.
            let _ = worker_gate.recv();
        });
        occupied_rx.await.expect("sole worker started");
        let mut read = std::pin::pin!(super::file(&fixture.home, &client, &root, &args, "read"));
        // This read path has no await before spawn_blocking. Its first poll
        // therefore queues the real worker after the valid scope check.
        std::future::poll_fn(|cx| {
            assert!(read.as_mut().poll(cx).is_pending(), "read must be queued");
            Poll::Ready(())
        })
        .await;
        fixture.stop();
        release_worker.send(()).expect("release worker");
        blocker.await.expect("owned blocker ended");
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("bounded dequeued read");
        assert!(
            result.is_err_and(|error| error.code == "permission_denied"),
            "a retired queued worker must not read or return file content"
        );
    });
}

#[tokio::test]
async fn dots_code_start_rechecks_authority_after_catalog_preparation() {
    if tokio::process::Command::new("node")
        .arg("--version")
        .output()
        .await
        .is_err()
    {
        return;
    }
    let fixture = Fixture::new();
    let ReplyGate {
        client,
        observed,
        release,
        server,
    } = reply_gate(&fixture, "capability_state").await;
    let args = fixture.args(json!({"source":"text('started after Stop')","yield_time_ms":100}));
    let call = crate::code_mode::start(&fixture.home, &client, &fixture.root, &args);
    let revoke = async {
        observed.await.expect("catalog preparation reached");
        fixture.stop();
        release.send(()).expect("release");
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(call, revoke)
    })
    .await
    .expect("bounded CodeMode preparation");
    server.await.expect("server");
    crate::code_mode::shutdown(&fixture.home).await;
    assert!(
        result.is_err(),
        "retired preparation must not start a code cell"
    );
}
