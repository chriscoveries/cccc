use super::*;

#[test]
fn queue_is_bounded_and_generation_changes_on_stop() {
    let mut supervisor = DeepSeekSupervisor::default();
    let root = tempfile::tempdir().expect("tempdir");
    let command = if cfg!(windows) {
        vec!["cmd".into(), "/C".into(), "more".into()]
    } else {
        vec!["sh".into(), "-c".into(), "cat".into()]
    };
    let generation = supervisor.start(&command, root.path(), &[]).expect("start");
    for _ in 0..MAX_PENDING_REQUESTS {
        supervisor.enqueue("prompt").expect("queue");
    }
    assert!(matches!(
        supervisor.enqueue("overflow"),
        Err(SupervisorError::QueueFull)
    ));
    supervisor.stop().expect("stop");
    assert_ne!(generation, supervisor.generation());
}

#[cfg(unix)]
#[test]
fn fake_acp_handshake_consumes_initialize_and_session_new() {
    let mut supervisor = DeepSeekSupervisor::default();
    let root = tempfile::tempdir().expect("tempdir");
    let script = r#"while IFS= read -r line; do
if printf '%s' "$line" | grep -q '"method":"initialize"'; then
  printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"fake","version":"0.1.0-rc.6"}}}'
elif printf '%s' "$line" | grep -q '"method":"session/new"'; then
  printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"fake-session"}}'
elif printf '%s' "$line" | grep -q '"prompt":\[' && printf '%s' "$line" | grep -q '"type":"text"'; then
  printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
else
  printf '%s\n' '{"jsonrpc":"2.0","id":3,"error":{"message":"prompt must be ContentBlock[]"}}'
fi
done"#
    .replace(
        "\"protocolVersion\":1",
        &format!("\"protocolVersion\":{}", cccc_contracts::DEEPSEEK_PROTOCOL_VERSION),
    );
    let command = vec!["sh".into(), "-c".into(), script];
    supervisor.start(&command, root.path(), &[]).expect("start");
    let session = supervisor
        .handshake(root.path(), &[], Duration::from_secs(2))
        .expect("handshake");
    assert_eq!(session, "fake-session");
    assert_eq!(supervisor.enqueue("hello").expect("enqueue"), 3);
    assert_eq!(supervisor.flush_one(&session).expect("flush"), Some(3));
    assert_eq!(
        supervisor
            .next_frame(Duration::from_secs(2))
            .expect("terminal")["result"]["stopReason"],
        "end_turn"
    );
    supervisor.stop().expect("stop");
}

#[cfg(unix)]
#[test]
fn stop_escalates_after_term_timeout() {
    let mut supervisor = DeepSeekSupervisor::default();
    let root = tempfile::tempdir().expect("tempdir");
    let ready = root.path().join("term-trap-ready");
    let command = vec![
        "sh".into(),
        "-c".into(),
        "trap '' TERM; : > \"$CCCC_DEEPSEEK_TEST_READY\"; sleep 30".into(),
    ];
    supervisor
        .start(
            &command,
            root.path(),
            &[(
                "CCCC_DEEPSEEK_TEST_READY".into(),
                ready.to_string_lossy().into_owned(),
            )],
        )
        .expect("start");
    let ready_deadline = Instant::now() + Duration::from_secs(2);
    while !ready.exists() && Instant::now() < ready_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(ready.exists(), "TERM trap fixture did not become ready");

    let started = std::time::Instant::now();
    supervisor.stop().expect("stop");
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(!supervisor.is_running());
}

#[cfg(unix)]
#[test]
fn failed_prompt_write_releases_the_reserved_protocol_id() {
    let mut supervisor = DeepSeekSupervisor::default();
    let root = tempfile::tempdir().expect("tempdir");
    supervisor
        .start(&["cat".into()], root.path(), &[])
        .expect("start");
    supervisor
        .child
        .as_mut()
        .expect("child")
        .stdin
        .take()
        .expect("stdin");
    let request_id = supervisor.enqueue("prompt").expect("enqueue");

    let result = supervisor.flush_one("fake-session");
    assert!(
        matches!(result, Err(SupervisorError::NotRunning)),
        "unexpected flush result: {result:?}"
    );
    assert!(
        supervisor
            .protocol
            .register(&serde_json::json!(request_id))
            .is_ok(),
        "a failed write must not leave an unsatisfiable pending response"
    );
    supervisor.stop().expect("stop");
}

#[test]
fn permission_request_id_collision_does_not_complete_the_active_prompt() {
    let mut supervisor = DeepSeekSupervisor::default();
    let (sender, receiver) = std::sync::mpsc::channel();
    supervisor.active_request_id = Some(3);
    supervisor.stdout_rx = Some(receiver);
    sender
        .send(Some(
            br#"{"jsonrpc":"2.0","id":3,"method":"session/request_permission","params":{"sessionId":"session","options":[]}}"#
                .to_vec(),
        ))
        .expect("permission frame");

    assert_eq!(
        supervisor
            .next_frame(Duration::from_millis(100))
            .expect("frame")["method"],
        "session/request_permission"
    );
    assert_eq!(supervisor.active_request_id, Some(3));
}

#[test]
fn recv_response_ignores_colliding_permission_request_and_tracks_it() {
    let mut supervisor = DeepSeekSupervisor::default();
    let (sender, receiver) = std::sync::mpsc::channel();
    supervisor
        .protocol
        .register(&serde_json::json!(2))
        .expect("register request id");
    supervisor.active_request_id = Some(2);
    supervisor.stdout_rx = Some(receiver);
    sender
        .send(Some(
            br#"{"jsonrpc":"2.0","id":2,"method":"session/request_permission","params":{"sessionId":"session","options":[]}}"#
                .to_vec(),
        ))
        .expect("permission frame");
    sender
        .send(Some(
            br#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s-1"}}"#.to_vec(),
        ))
        .expect("response frame");

    let response = supervisor
        .recv_response(2, Duration::from_millis(100))
        .expect("matching response");
    assert_eq!(response["result"]["sessionId"], "s-1");
    assert_eq!(supervisor.active_request_id, None);
    assert!(supervisor.pending_permissions.contains("2"));
}

#[test]
fn recv_response_keeps_active_request_when_only_colliding_permission_arrives() {
    let mut supervisor = DeepSeekSupervisor::default();
    let (sender, receiver) = std::sync::mpsc::channel();
    supervisor
        .protocol
        .register(&serde_json::json!(2))
        .expect("register request id");
    supervisor.active_request_id = Some(2);
    supervisor.stdout_rx = Some(receiver);
    sender
        .send(Some(
            br#"{"jsonrpc":"2.0","id":2,"method":"session/request_permission","params":{"sessionId":"session","options":[]}}"#
                .to_vec(),
        ))
        .expect("permission frame");
    drop(sender);

    assert!(matches!(
        supervisor.recv_response(2, Duration::from_millis(100)),
        Err(SupervisorError::Eof)
    ));
    assert_eq!(supervisor.active_request_id, Some(2));
    assert!(supervisor.pending_permissions.contains("2"));
}

#[cfg(unix)]
#[test]
fn unread_stdout_frames_apply_bounded_backpressure() {
    let mut supervisor = DeepSeekSupervisor::default();
    let root = tempfile::tempdir().expect("tempdir");
    let drained = root.path().join("all-frames-written");
    let script = r#"i=0
while [ "$i" -lt 10000 ]; do
  printf '%s\n' '{"jsonrpc":"2.0","method":"session/update"}'
  i=$((i + 1))
done
: > "$CCCC_DEEPSEEK_TEST_DRAINED"
sleep 2"#;
    supervisor
        .start(
            &["sh".into(), "-c".into(), script.into()],
            root.path(),
            &[(
                "CCCC_DEEPSEEK_TEST_DRAINED".into(),
                drained.to_string_lossy().into_owned(),
            )],
        )
        .expect("start");

    std::thread::sleep(Duration::from_secs(1));
    assert!(
        !drained.exists(),
        "an unread provider stream must not accumulate without a fixed bound"
    );
    supervisor.stop().expect("stop");
}
