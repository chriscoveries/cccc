use super::configure_custom_codex_mcp_env_vars;
use super::launcher::{prepend_executable_dir, resolve_on_path, valid_public_launcher};
use super::overrides::{append_global_user_mcp_overrides, append_mcp_overrides};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

fn actor_context() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("CCCC_HOME".into(), "/tmp/private-home".into()),
        ("CCCC_GROUP_ID".into(), "group-test".into()),
        ("CCCC_ACTOR_ID".into(), "actor-test".into()),
    ])
}

const INLINE_SERVER_CONFIG: &str = concat!(
    "mcp_servers.cccc={command=\"cccc\",args=[\"mcp\"],",
    "enabled_tools=[\"status\"],tools=[\"status\"],",
    "env_vars=[\"CUSTOM_TOKEN\",\"CCCC_GROUP_ID\"],",
    "env={CUSTOM_TOKEN=\"keep-private\",CCCC_HOME=\"/tmp/private-home\"}}"
);

#[test]
fn custom_codex_merges_scoped_context_into_explicit_inline_server_config() {
    let mut command = vec![
        "codex".into(),
        "-c".into(),
        INLINE_SERVER_CONFIG.into(),
        "--".into(),
        "prompt text".into(),
    ];
    let mut environment = actor_context();
    environment.insert("CUSTOM_TOKEN".into(), "parent-secret".into());

    let configured = configure_custom_codex_mcp_env_vars(&mut command, &environment, false)
        .expect("context is available");
    assert!(configured);

    assert_eq!(&command[..3], ["codex", "-c", INLINE_SERVER_CONFIG]);
    let separator = command
        .iter()
        .position(|argument| argument == "--")
        .expect("prompt separator");
    assert_eq!(&command[separator..], ["--", "prompt text"]);
    let env_vars_override = command
        .windows(2)
        .find(|pair| pair[0] == "-c" && pair[1].starts_with("mcp_servers.cccc.env_vars="))
        .expect("context override");
    assert_eq!(
        env_vars_override[1],
        concat!(
            "mcp_servers.cccc.env_vars=[\"CUSTOM_TOKEN\",\"CCCC_GROUP_ID\",",
            "\"CCCC_HOME\",\"CCCC_ACTOR_ID\"]"
        )
    );
    assert!(!env_vars_override[1].contains("CUSTOM_TOKEN=\"parent-secret\""));
}

#[test]
fn custom_codex_respects_later_dotted_overrides_and_owner_binding() {
    let mut command = vec![
        "codex".into(),
        "-c".into(),
        concat!(
            "mcp_servers.cccc={command=\"cccc\",args=[\"mcp\"],",
            "enabled_tools=[\"status\"],env_vars=[\"FIRST\"]}"
        )
        .into(),
        "--config=mcp_servers.cccc.env_vars=[\"LATER\",\"CCCC_MCP_BINDING_FILE\"]".into(),
    ];
    let mut environment = actor_context();

    let configured = configure_custom_codex_mcp_env_vars(&mut command, &environment, false)
        .expect("context is available");
    assert!(configured);
    let first = command
        .windows(2)
        .filter(|pair| pair[0] == "-c" && pair[1].starts_with("mcp_servers.cccc.env_vars="))
        .next_back()
        .expect("unbound context override");
    assert_eq!(
        first[1],
        "mcp_servers.cccc.env_vars=[\"LATER\",\"CCCC_HOME\",\"CCCC_GROUP_ID\",\"CCCC_ACTOR_ID\"]"
    );
    assert!(!first[1].contains("CCCC_MCP_BINDING_FILE"));

    environment.insert(
        "CCCC_MCP_BINDING_FILE".into(),
        "/tmp/owner/binding.json".into(),
    );
    let configured = configure_custom_codex_mcp_env_vars(&mut command, &environment, true)
        .expect("owner binding is available");
    assert!(configured);
    let final_override = command
        .windows(2)
        .filter(|pair| pair[0] == "-c" && pair[1].starts_with("mcp_servers.cccc.env_vars="))
        .next_back()
        .expect("owner-bound context override");
    assert_eq!(
        final_override[1],
        concat!(
            "mcp_servers.cccc.env_vars=[\"LATER\",\"CCCC_HOME\",\"CCCC_GROUP_ID\",",
            "\"CCCC_ACTOR_ID\",\"CCCC_MCP_BINDING_FILE\"]"
        )
    );
}

#[test]
fn custom_codex_keeps_disabled_and_unrelated_commands_unchanged() {
    let mut disabled = vec![
        "codex".into(),
        "-c".into(),
        "mcp_servers.cccc.enabled=false".into(),
    ];
    let disabled_before = disabled.clone();
    let configured = configure_custom_codex_mcp_env_vars(&mut disabled, &BTreeMap::new(), false)
        .expect("disabled server is left alone");
    assert!(!configured);
    assert_eq!(disabled, disabled_before);

    let mut other = vec!["claude".into(), "--print".into()];
    let other_before = other.clone();
    let configured = configure_custom_codex_mcp_env_vars(&mut other, &actor_context(), false)
        .expect("other commands are left alone");
    assert!(!configured);
    assert_eq!(other, other_before);

    let mut lookalike = vec![
        "codex.preview".into(),
        "-c".into(),
        INLINE_SERVER_CONFIG.into(),
    ];
    let lookalike_before = lookalike.clone();
    let configured = configure_custom_codex_mcp_env_vars(&mut lookalike, &actor_context(), false)
        .expect("non-Codex executable is left alone");
    assert!(!configured);
    assert_eq!(lookalike, lookalike_before);

    let mut no_server = vec!["codex".into(), "--model".into(), "gpt-test".into()];
    let no_server_before = no_server.clone();
    let configured = configure_custom_codex_mcp_env_vars(&mut no_server, &BTreeMap::new(), false)
        .expect("commands without a CCCC entry are left alone");
    assert!(!configured);
    assert_eq!(no_server, no_server_before);
}

#[test]
fn custom_codex_rejects_protected_env_conflicts_without_exposing_values() {
    let mut command = vec![
        "codex".into(),
        "-c".into(),
        "mcp_servers.cccc={command=\"cccc\",env={CCCC_ACTOR_ID=\"other-actor-secret\"}}".into(),
    ];
    let original = command.clone();
    let error = configure_custom_codex_mcp_env_vars(&mut command, &actor_context(), false)
        .expect_err("conflicting actor ID must refuse launch");

    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(!error.to_string().contains("other-actor-secret"));
    assert_eq!(command, original);
}

#[test]
fn custom_codex_rejects_a_caller_supplied_binding_even_when_parent_env_matches() {
    let binding = "/tmp/caller/binding.json";
    let mut command = vec![
        "codex".into(),
        "-c".into(),
        concat!(
            "mcp_servers.cccc={command=\"cccc\",env={",
            "CCCC_MCP_BINDING_FILE=\"/tmp/caller/binding.json\"}}"
        )
        .into(),
    ];
    let original = command.clone();
    let mut environment = actor_context();
    environment.insert("CCCC_MCP_BINDING_FILE".into(), binding.into());

    let error = configure_custom_codex_mcp_env_vars(&mut command, &environment, false)
        .expect_err("only the session owner can allowlist a binding");

    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(!error.to_string().contains(binding));
    assert_eq!(command, original);
}

#[test]
fn actor_mcp_overrides_are_scoped_and_precede_app_server() {
    let mut command = vec![
        "codex".into(),
        "-m".into(),
        "glm-test".into(),
        "app-server".into(),
        "--listen".into(),
        "ws://127.0.0.1:0".into(),
    ];
    append_mcp_overrides(
        &mut command,
        Path::new("/tmp/cccc home"),
        Path::new("/tmp/cccc bin/cccc"),
        "g_test",
        "backend",
    );

    let app_server = command
        .iter()
        .position(|item| item == "app-server")
        .expect("app-server");
    let overrides = &command[..app_server];
    assert!(overrides.contains(&"mcp_servers.cccc.command=\"/tmp/cccc bin/cccc\"".into()));
    assert!(overrides.contains(&"mcp_servers.cccc.args=[\"mcp\"]".into()));
    assert!(overrides.contains(&"mcp_servers.cccc.env.CCCC_HOME=\"/tmp/cccc home\"".into()));
    assert!(overrides.contains(&"mcp_servers.cccc.env.CCCC_GROUP_ID=\"g_test\"".into()));
    assert!(overrides.contains(&"mcp_servers.cccc.env.CCCC_ACTOR_ID=\"backend\"".into()));
    assert_eq!(
        &command[app_server..],
        ["app-server", "--listen", "ws://127.0.0.1:0"]
    );
    assert!(!command.iter().any(|item| item.starts_with("hooks.")));
}

#[test]
fn actor_mcp_overrides_stay_before_a_prompt_tail() {
    let mut command = vec![
        "codex".into(),
        "--search".into(),
        "--".into(),
        "prompt".into(),
    ];
    append_mcp_overrides(
        &mut command,
        Path::new("/tmp/home"),
        Path::new("/tmp/cccc"),
        "g_test",
        "peer",
    );

    let separator = command
        .iter()
        .position(|item| item == "--")
        .expect("separator");
    assert_eq!(&command[separator..], ["--", "prompt"]);
    assert!(
        command[..separator]
            .iter()
            .any(|item| item.starts_with("mcp_servers.cccc.command="))
    );
}

#[test]
fn global_voice_mcp_has_user_authority_without_an_implicit_group() {
    let mut command = vec![
        "codex".into(),
        "-c".into(),
        "model=\"gpt-test\"".into(),
        "app-server".into(),
    ];
    append_global_user_mcp_overrides(
        &mut command,
        Path::new("/tmp/cccc home"),
        Path::new("/tmp/cccc bin/cccc"),
    );

    let app_server = command
        .iter()
        .position(|item| item == "app-server")
        .expect("app-server");
    let overrides = &command[..app_server];
    assert!(overrides.contains(&"mcp_servers.cccc.env.CCCC_GROUP_ID=\"\"".into()));
    assert!(overrides.contains(&"mcp_servers.cccc.env.CCCC_ACTOR_ID=\"user\"".into()));
    assert!(overrides.contains(&"mcp_servers.cccc.env.CCCC_MCP_TOOL_PROFILE=\"full\"".into()));
    assert!(command[app_server + 1..].is_empty());
}

#[test]
fn public_launcher_override_requires_an_absolute_cccc_file() {
    let temp = tempfile::tempdir().expect("tempdir");
    let launcher = temp
        .path()
        .join(if cfg!(windows) { "cccc.exe" } else { "cccc" });
    let private = temp.path().join(if cfg!(windows) {
        "cccc-rust.exe"
    } else {
        "cccc-rust"
    });
    fs::write(&launcher, b"launcher").expect("write launcher");
    fs::write(&private, b"private").expect("write private");

    assert!(valid_public_launcher(&launcher));
    assert!(!valid_public_launcher(&private));
    assert!(!valid_public_launcher(Path::new("cccc")));
}

#[test]
fn prepends_binary_directory_without_duplicate() {
    let mut env = BTreeMap::from([("PATH".into(), "/usr/bin:/tmp/bin".into())]);
    prepend_executable_dir(&mut env, Path::new("/tmp/bin/cccc"));
    let paths = std::env::split_paths(env.get("PATH").expect("path")).collect::<Vec<_>>();
    assert_eq!(
        paths.first().map(std::path::PathBuf::as_path),
        Some(Path::new("/tmp/bin"))
    );
    assert_eq!(
        paths
            .iter()
            .filter(|path| *path == Path::new("/tmp/bin"))
            .count(),
        1
    );
}

#[test]
fn resolves_relative_path_entries_against_the_daemon_cwd() {
    let temp = tempfile::tempdir().expect("tempdir");
    let bin = temp.path().join("bin");
    fs::create_dir(&bin).expect("bin");
    let executable = bin.join(if cfg!(windows) { "cccc.exe" } else { "cccc" });
    fs::write(&executable, b"launcher").expect("write launcher");
    let paths = std::env::join_paths([Path::new("bin")]).expect("relative PATH");

    assert_eq!(
        resolve_on_path(&paths, Some(temp.path())).as_deref(),
        Some(executable.as_path())
    );
}

#[test]
fn resolves_absolute_path_entries_without_a_daemon_cwd() {
    let temp = tempfile::tempdir().expect("tempdir");
    let executable = temp
        .path()
        .join(if cfg!(windows) { "cccc.exe" } else { "cccc" });
    fs::write(&executable, b"launcher").expect("write launcher");
    let paths = std::env::join_paths([temp.path()]).expect("absolute PATH");

    assert_eq!(
        resolve_on_path(&paths, None).as_deref(),
        Some(executable.as_path())
    );
}
