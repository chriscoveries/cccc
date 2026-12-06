//! Devin's terminal UI does not hand its session id to the launching process.
//! The supported observation surface is the CLI itself: `devin list --format
//! json` reads the same session store the launch uses. The probe keeps the
//! launch's privilege wrapper (for example `sudo ... managed-devin`) so the
//! listing is taken as the runtime user, not as the CCCC daemon. A listing
//! is store-wide, so it only corroborates the session lock held by the live
//! managed launch.
use super::{
    command_fingerprint, model_from_command, read, resume_enabled, string, workspace_path, write,
    write_recorded,
};
use cccc_contracts::utc_now;
use cccc_core::HomeLayout;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MANAGED_RECORD_VERSION: u64 = 2;
const MANAGED_TRANSPORT: &str = "devin_pty";
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const CAPTURE_TIMEOUT: Duration = Duration::from_secs(45);
const CAPTURE_INTERVAL: Duration = Duration::from_millis(750);

// A pending capture must not recreate a receipt after explicit new-session
// has stopped the previous process and removed its receipt.
pub(super) static CAPTURE_COMMIT: Mutex<()> = Mutex::new(());

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Probe {
    command: Vec<String>,
}

impl Probe {
    #[cfg(test)]
    pub(crate) fn command(&self) -> &[String] {
        &self.command
    }
}

fn provider_index(command: &[String]) -> Option<usize> {
    for (index, part) in command.iter().enumerate() {
        if part == "--" {
            return None;
        }
        // A wrapper assignment can end in a path component named "devin".
        if index > 0 && part.contains('=') {
            continue;
        }
        let name = Path::new(part).file_name().and_then(|name| name.to_str())?;
        let name = name.strip_suffix(".exe").unwrap_or(name);
        if name == "devin" || name.ends_with("-devin") {
            return Some(index);
        }
        // A shell's command string is opaque argv text, not a provider argv we
        // can safely probe or edit. Its operands may contain the word `devin`.
        if matches!(
            name,
            "sh" | "bash" | "dash" | "ash" | "zsh" | "fish" | "cmd" | "powershell" | "pwsh"
        ) {
            return None;
        }
    }
    None
}

pub(crate) const fn resumable_platform() -> bool {
    cfg!(target_os = "linux")
}

/// Build a `list --format json` invocation through the same command prefix as
/// the runtime. The provider executable is the first argv item whose basename
/// is or ends in `devin`; privilege wrappers such as `sudo` and `env` stay in
/// front of it. A shell `-c` wrapper has no such item and is not probed.
pub(crate) fn probe(launch_command: &[String]) -> Option<Probe> {
    let provider = provider_index(launch_command)?;
    let mut command = launch_command[..=provider].to_vec();
    command.extend(["list".into(), "--format".into(), "json".into()]);
    Some(Probe { command })
}

/// Whether the operator already chose the conversation in the launch command.
/// CCCC never overrides an explicit resume/continue flag.
pub(crate) fn has_resume_override(command: &[String]) -> bool {
    let provider = provider_index(command).unwrap_or(0);
    let end = command
        .iter()
        .skip(provider + 1)
        .position(|part| part == "--")
        .map(|index| provider + 1 + index)
        .unwrap_or(command.len());
    let start = (provider + 1).min(end);
    command[start..end].iter().any(|part| {
        matches!(part.as_str(), "-r" | "--resume" | "-c" | "--continue")
            || part.starts_with("--resume=")
    })
}

/// Append Devin's resume flag before a `--` prompt separator. Appending rather
/// than inserting after argv[0] is deliberate: in `sudo ... managed-devin`
/// launches everything after the provider executable belongs to the provider,
/// while an item inserted near the front would be parsed by sudo.
pub(crate) fn inject_resume(command: &mut Vec<String>, session_id: &str) {
    let Some(provider) = provider_index(command) else {
        return;
    };
    let end = command
        .iter()
        .skip(provider + 1)
        .position(|part| part == "--")
        .map(|index| provider + 1 + index)
        .unwrap_or(command.len());
    command.splice(end..end, ["-r".into(), session_id.into()]);
}

/// The saved session this launch may continue. Besides the ordinary workspace,
/// command and model fences, Devin is bound to the session-store selection:
/// DEVIN_SESSIONS_DIR/DEVIN_SESSION_STORE plus the home locations used when
/// those variables are absent. A wrong-store receipt is left untouched for the
/// replacement notice; a malformed or unusable matching receipt is marked so
/// the Actor listing reports it instead of silently losing that fact.
pub(crate) fn prepare_managed(
    home: &HomeLayout,
    group_id: &str,
    actor_id: &str,
    cwd: &Path,
    base_command: &[String],
    environment: &BTreeMap<String, String>,
) -> io::Result<Option<String>> {
    if !resumable_platform() || !resume_enabled() || has_resume_override(base_command) {
        return Ok(None);
    }
    let Some(resume_probe) = probe(base_command) else {
        return Ok(None);
    };
    let Ok(mut document) = read(home, group_id, actor_id) else {
        return Ok(None);
    };
    if document.get("v").and_then(Value::as_u64) != Some(MANAGED_RECORD_VERSION)
        || string(&document, "kind") != "runtime_session"
        || string(&document, "transport") != MANAGED_TRANSPORT
        || string(&document, "runtime") != "devin"
        || string(&document, "workspace_path") != workspace_path(cwd)
        || string(&document, "command_fingerprint") != command_fingerprint(base_command)
        || string(&document, "model") != model_from_command(base_command)
        || string(&document, "identity_fingerprint") != identity_fingerprint(environment)
        || !string(&document, "provider_thread_id").is_empty()
    {
        return Ok(None);
    }
    let session_id = string(&document, "provider_session_id");
    let unusable = if session_id.is_empty() {
        Some("no Devin session id was captured for this Actor")
    } else if !valid_session_id(&session_id) {
        Some("the saved Devin session id is invalid")
    } else if string(&document, "status") != "usable"
        || document.get("resume_eligible").and_then(Value::as_bool) != Some(true)
    {
        Some("the saved Devin session is marked unusable")
    } else {
        None
    };
    if let Some(reason) = unusable {
        if string(&document, "last_resume_error") != reason
            || document.get("resume_eligible").and_then(Value::as_bool) != Some(false)
        {
            document.insert("resume_eligible".into(), json!(false));
            document.insert("last_resume_error".into(), json!(reason));
            document.insert("updated_at".into(), json!(utc_now()));
            write(home, group_id, actor_id, &document)?;
        }
        return Ok(None);
    }
    match list_sessions(&resume_probe, cwd, environment).and_then(|output| listed_ids(&output)) {
        Ok(ids) if !ids.contains(&session_id) => {
            let reason = "the saved Devin session is not present in this store and workspace";
            document.insert("status".into(), json!("missing"));
            document.insert("resume_eligible".into(), json!(false));
            document.insert("last_resume_error".into(), json!(reason));
            document.insert("updated_at".into(), json!(utc_now()));
            write(home, group_id, actor_id, &document)?;
            return Ok(None);
        }
        Ok(_) => {}
        Err(error) => {
            // The resume path itself may still work when a listing probe
            // cannot run; absence is only binding when the probe succeeds.
            tracing::warn!(%error, %group_id, %actor_id, "Devin saved-session probe failed");
        }
    }
    Ok(Some(session_id))
}

fn identity_fingerprint(environment: &BTreeMap<String, String>) -> String {
    let effective = [
        "DEVIN_SESSIONS_DIR",
        "DEVIN_SESSION_STORE",
        "DEVIN_MODEL",
        "HOME",
        "USERPROFILE",
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
    ]
    .map(|key| {
        let value = environment
            .get(key)
            .cloned()
            .or_else(|| std::env::var_os(key).map(|value| value.to_string_lossy().into_owned()));
        (key, value)
    });
    let encoded = serde_json::to_vec(&effective).expect("Devin identity environment serializes");
    format!("{:x}", Sha256::digest(encoded))
}

fn valid_session_id(value: &str) -> bool {
    (3..=128).contains(&value.len())
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
}

fn listed_ids(output: &str) -> io::Result<BTreeSet<String>> {
    let listed: Value = serde_json::from_str(output)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    let rows = listed
        .as_array()
        .ok_or_else(|| io::Error::other("devin list did not return a JSON array"))?;
    Ok(rows
        .iter()
        .filter_map(|row| row["id"].as_str())
        .filter(|id| valid_session_id(id))
        .map(str::to_owned)
        .collect())
}

fn sessions(
    output: &str,
    started_epoch: u64,
    baseline: &BTreeSet<String>,
) -> io::Result<Vec<String>> {
    let listed: Value = serde_json::from_str(output)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    let rows = listed
        .as_array()
        .ok_or_else(|| io::Error::other("devin list did not return a JSON array"))?;
    let mut ids = BTreeSet::new();
    for row in rows {
        let id = row["id"].as_str().unwrap_or_default();
        let young = row["last_activity_at"]
            .as_u64()
            .is_none_or(|activity| activity.saturating_add(1) >= started_epoch);
        // The timestamp has second resolution. Allow one second of clock/skew
        // around process creation, and always reject a conversation already
        // present before this launch: last_activity_at alone cannot tell a
        // just-stopped old session apart from a new one.
        if valid_session_id(id) && young && !baseline.contains(id) {
            ids.insert(id.to_owned());
        }
    }
    Ok(ids.into_iter().collect())
}

fn list_sessions(
    probe: &Probe,
    cwd: &Path,
    environment: &BTreeMap<String, String>,
) -> io::Result<String> {
    let (program, args) = probe
        .command
        .split_first()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "empty Devin probe"))?;
    let mut process = cccc_runtime::background_command(program);
    process.args(args).current_dir(cwd).envs(environment);
    let output =
        cccc_runtime::capture_command_blocking(&mut process, None, PROBE_TIMEOUT, 1_000_000)?;
    if output.status.code() != Some(0) {
        return Err(io::Error::other(format!(
            "devin list probe exited with status {:?}",
            output.status.code()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The sessions already present immediately before a fresh launch. Capture
/// subtracts this set afterwards, so a just-stopped conversation in the same
/// workspace cannot be mistaken for the new one merely because its activity
/// timestamp is still current.
pub(crate) fn capture_baseline(
    probe: &Probe,
    cwd: &Path,
    environment: &BTreeMap<String, String>,
) -> io::Result<BTreeSet<String>> {
    let output = list_sessions(probe, cwd, environment)?;
    listed_ids(&output)
}

#[cfg(target_os = "linux")]
mod live_lock;

/// Corroborate the listed ID with the session lock and database descriptors
/// of the managed PTY's process tree. Platforms without this observation
/// retain explicit CLI resume.
fn attributed_session(pid: u32, candidates: &[String]) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        live_lock::attributed_session(pid, candidates)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, candidates);
        None
    }
}

/// A new list row only narrows the candidates. A second CLI in the same store
/// and workspace can produce a row before this PTY has opened its own session.
pub(crate) fn capture_fresh(
    home: HomeLayout,
    launch: cccc_runtime::SessionStatus,
    base_command: Vec<String>,
    environment: BTreeMap<String, String>,
    probe: Probe,
    baseline: BTreeSet<String>,
    started_epoch: u64,
) {
    let Some(pid) = launch.pid else {
        return;
    };
    std::thread::spawn(move || {
        let cccc_runtime::SessionStatus {
            group_id,
            actor_id,
            cwd,
            started_at,
            actor_generation,
            ..
        } = launch;
        let still_this_launch = || {
            super::super::actor_runtime::status(&group_id, &actor_id).is_some_and(|status| {
                status.running
                    && status.pid == Some(pid)
                    && status.started_at == started_at
                    && status.actor_generation == actor_generation
            })
        };
        let started = std::time::Instant::now();
        let mut last_error = String::new();
        while started.elapsed() < CAPTURE_TIMEOUT {
            if !still_this_launch() {
                return;
            }
            match list_sessions(&probe, &cwd, &environment)
                .and_then(|output| sessions(&output, started_epoch, &baseline))
            {
                Ok(ids) if !ids.is_empty() => {
                    let Some(session_id) = attributed_session(pid, &ids) else {
                        last_error =
                            "no uniquely attributed Devin session in the managed process tree"
                                .into();
                        std::thread::sleep(CAPTURE_INTERVAL);
                        continue;
                    };
                    let Ok(commit) = CAPTURE_COMMIT.lock() else {
                        return;
                    };
                    if !still_this_launch() {
                        return;
                    }
                    let recorded = record_managed(
                        &home,
                        &group_id,
                        &actor_id,
                        &cwd,
                        &base_command,
                        &environment,
                        &session_id,
                    );
                    drop(commit);
                    match recorded {
                        Ok(()) => super::announce_replaced(&home, &group_id, &actor_id),
                        Err(error) => {
                            tracing::warn!(%error, %group_id, %actor_id, "failed to record Devin session receipt");
                        }
                    }
                    return;
                }
                Ok(_) => {}
                Err(error) => last_error = error.to_string(),
            }
            std::thread::sleep(CAPTURE_INTERVAL);
        }
        if !last_error.is_empty() {
            tracing::warn!(%group_id, %actor_id, error=%last_error, "Devin session id was not captured");
        }
    });
}

pub(crate) fn record_managed(
    home: &HomeLayout,
    group_id: &str,
    actor_id: &str,
    cwd: &Path,
    base_command: &[String],
    environment: &BTreeMap<String, String>,
    session_id: &str,
) -> io::Result<()> {
    if !resume_enabled() {
        return Ok(());
    }
    if !valid_session_id(session_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Devin session id",
        ));
    }
    let now = utc_now();
    let document = Map::from_iter([
        ("v".into(), json!(MANAGED_RECORD_VERSION)),
        ("kind".into(), json!("runtime_session")),
        ("transport".into(), json!(MANAGED_TRANSPORT)),
        ("group_id".into(), json!(group_id)),
        ("actor_id".into(), json!(actor_id)),
        ("runtime".into(), json!("devin")),
        ("workspace_path".into(), json!(workspace_path(cwd))),
        (
            "command_fingerprint".into(),
            json!(command_fingerprint(base_command)),
        ),
        ("model".into(), json!(model_from_command(base_command))),
        (
            "identity_fingerprint".into(),
            json!(identity_fingerprint(environment)),
        ),
        ("provider_session_id".into(), json!(session_id)),
        ("provider_thread_id".into(), json!("")),
        (
            "resume_command_hint".into(),
            json!(format!("-r {session_id}")),
        ),
        ("captured_from".into(), json!("devin_list_start")),
        ("status".into(), json!("usable")),
        ("resume_eligible".into(), json!(true)),
        ("last_seen_at".into(), json!(now)),
        ("last_resume_attempt_at".into(), json!("")),
        ("last_resume_error".into(), json!("")),
        ("failure_count".into(), json!(0)),
        ("updated_at".into(), json!(utc_now())),
    ]);
    write_recorded(home, group_id, actor_id, document)
}

pub(crate) fn unix_epoch_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_preserves_privilege_and_environment_wrappers() {
        let direct = vec!["devin".into(), "--model".into(), "swe".into()];
        assert_eq!(
            probe(&direct).expect("direct probe").command(),
            ["devin", "list", "--format", "json"]
        );
        let sudo = vec![
            "sudo".into(),
            "-n".into(),
            "/opt/bin/managed-devin".into(),
            "--model".into(),
            "swe".into(),
        ];
        assert_eq!(
            probe(&sudo).expect("sudo probe").command(),
            [
                "sudo",
                "-n",
                "/opt/bin/managed-devin",
                "list",
                "--format",
                "json"
            ]
        );
        let environment = vec![
            "env".into(),
            "DEVIN_SESSIONS_DIR=/store/devin".into(),
            "devin".into(),
        ];
        assert_eq!(
            probe(&environment).expect("environment probe").command(),
            [
                "env",
                "DEVIN_SESSIONS_DIR=/store/devin",
                "devin",
                "list",
                "--format",
                "json"
            ]
        );
        assert!(probe(&["sh".into(), "-c".into(), "devin".into()]).is_none());
        let mut shell = vec!["sh".into(), "-c".into(), "devin".into()];
        inject_resume(&mut shell, "amber-fox");
        assert_eq!(shell, ["sh", "-c", "devin"]);
    }

    #[test]
    fn injection_appends_before_the_prompt_separator_and_override_is_detected() {
        let mut command = vec![
            "sudo".into(),
            "-n".into(),
            "managed-devin".into(),
            "--model".into(),
            "swe".into(),
            "--".into(),
            "work".into(),
        ];
        inject_resume(&mut command, "amber-fox");
        assert_eq!(
            command,
            [
                "sudo",
                "-n",
                "managed-devin",
                "--model",
                "swe",
                "-r",
                "amber-fox",
                "--",
                "work"
            ]
        );
        for override_command in [
            vec!["devin".into(), "-r".into(), "saved".into()],
            vec!["devin".into(), "--resume=saved".into()],
            vec!["devin".into(), "--continue".into()],
        ] {
            assert!(has_resume_override(&override_command));
        }
        assert!(has_resume_override(&command));
        assert!(!has_resume_override(&[
            "devin".into(),
            "--".into(),
            "-r".into()
        ]));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn missing_or_unusable_saved_ids_are_reported_without_resuming() {
        use cccc_core::GroupStore;
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        home.initialize().expect("initialize");
        let group = GroupStore::new(home.clone())
            .expect("store")
            .create("Devin receipt", "")
            .expect("group");
        let workspace = temp.path().join("workspace");
        std::fs::create_dir(&workspace).expect("workspace");
        let bin = temp.path().join("bin");
        std::fs::create_dir(&bin).expect("bin");
        let script = bin.join("devin");
        std::fs::write(
            &script,
            r#"#!/bin/sh
printf '%s\n' '[{"id":"amber-fox","last_activity_at":1}]'
"#,
        )
        .expect("fake devin");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
            .expect("permissions");
        let command = vec![
            script.to_string_lossy().into_owned(),
            "--model".into(),
            "swe".into(),
        ];
        let environment = BTreeMap::new();
        record_managed(
            &home,
            &group.group_id,
            "devin-1",
            &workspace,
            &command,
            &environment,
            "amber-fox",
        )
        .expect("record Devin session");
        assert_eq!(
            prepare_managed(
                &home,
                &group.group_id,
                "devin-1",
                &workspace,
                &command,
                &environment,
            )
            .expect("prepare")
            .as_deref(),
            Some("amber-fox")
        );

        for (id, status, eligible, reason) in [
            (
                "bad id",
                "usable",
                true,
                "the saved Devin session id is invalid",
            ),
            (
                "amber-fox",
                "broken",
                true,
                "the saved Devin session is marked unusable",
            ),
            (
                "",
                "usable",
                true,
                "no Devin session id was captured for this Actor",
            ),
        ] {
            let mut document = read(&home, &group.group_id, "devin-1").expect("receipt");
            document.insert("provider_session_id".into(), json!(id));
            document.insert("status".into(), json!(status));
            document.insert("resume_eligible".into(), json!(eligible));
            document.insert("last_resume_error".into(), json!(""));
            write(&home, &group.group_id, "devin-1", &document).expect("write receipt");
            assert!(
                prepare_managed(
                    &home,
                    &group.group_id,
                    "devin-1",
                    &workspace,
                    &command,
                    &environment,
                )
                .expect("prepare")
                .is_none()
            );
            assert_eq!(
                read(&home, &group.group_id, "devin-1").expect("reported receipt")["last_resume_error"],
                reason
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_saved_id_absent_from_the_store_is_reported_without_resuming() {
        use cccc_core::GroupStore;
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        home.initialize().expect("initialize");
        let group = GroupStore::new(home.clone())
            .expect("store")
            .create("Devin missing session", "")
            .expect("group");
        let workspace = temp.path().join("workspace");
        std::fs::create_dir(&workspace).expect("workspace");
        let bin = temp.path().join("bin");
        std::fs::create_dir(&bin).expect("bin");
        let script = bin.join("devin");
        std::fs::write(
            &script,
            "#!/bin/sh
printf '[]\n'
",
        )
        .expect("fake devin");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
            .expect("permissions");
        let command = vec![script.to_string_lossy().into_owned()];
        let environment = BTreeMap::new();
        record_managed(
            &home,
            &group.group_id,
            "devin-1",
            &workspace,
            &command,
            &environment,
            "amber-fox",
        )
        .expect("record Devin session");

        assert!(
            prepare_managed(
                &home,
                &group.group_id,
                "devin-1",
                &workspace,
                &command,
                &environment,
            )
            .expect("prepare")
            .is_none()
        );
        let stored = read(&home, &group.group_id, "devin-1").expect("reported receipt");
        assert_eq!(stored["status"], "missing");
        assert_eq!(stored["resume_eligible"], false);
        assert_eq!(
            stored["last_resume_error"],
            "the saved Devin session is not present in this store and workspace"
        );
    }

    #[test]
    fn list_output_accepts_only_valid_young_session_ids() {
        let output = json!([
            {"id":"amber-fox","last_activity_at":101},
            {"id":"older-cat","last_activity_at":98},
            {"id":"bad id","last_activity_at":102},
            {"id":"amber-fox","last_activity_at":103}
        ])
        .to_string();
        let baseline = BTreeSet::from(["older-cat".to_owned()]);
        assert_eq!(
            sessions(&output, 100, &baseline).expect("sessions"),
            ["amber-fox"]
        );
        let baseline = BTreeSet::from(["amber-fox".to_owned()]);
        assert!(
            sessions(&output, 100, &baseline)
                .expect("sessions")
                .is_empty()
        );
    }
}
