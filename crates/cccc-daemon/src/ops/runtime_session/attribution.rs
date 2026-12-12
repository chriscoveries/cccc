//! Optional local launch history, independent of replaceable resume receipts.
//! Only a completed managed attachment supplies an identity. Terminal output,
//! filenames discovered later and environment-provided session IDs never do.
use crate::ops::codex_voice_analyst::AnalystSession;
use cccc_contracts::{Actor, ActorRuntime, utc_now};
use cccc_core::{GroupStore, HomeLayout};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

struct Launch<'a> {
    group: &'a str,
    actor: &'a str,
    runtime: ActorRuntime,
    workspace: &'a Path,
    generation: &'a str,
    provider: &'a str,
    resumed: bool,
    rollout: Option<&'a str>,
}

fn absolute(path: &Path) -> bool {
    path.is_absolute()
        && path.parent().is_some()
        && path.to_str().is_some_and(|s| !s.contains('\0'))
        && !path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
}

fn store_root(runtime: ActorRuntime, env: &BTreeMap<String, String>) -> Option<PathBuf> {
    let home = || env.get("HOME").map(PathBuf::from).filter(|p| absolute(p));
    let configured = |key: &str| env.get(key).map(PathBuf::from);
    let path = match runtime {
        ActorRuntime::Codex => {
            configured("CODEX_HOME").or_else(|| home().map(|p| p.join(".codex")))?
        }
        ActorRuntime::Claude => {
            configured("CLAUDE_CONFIG_DIR").or_else(|| home().map(|p| p.join(".claude")))?
        }
        ActorRuntime::Antigravity => home()?.join(".gemini"),
        ActorRuntime::Devin => configured("XDG_DATA_HOME")
            .or_else(|| home().map(|p| p.join(".local/share")))?
            .join("devin/cli"),
        // A sticky profile may select a different store. Require an explicit root.
        ActorRuntime::Hermes => configured("HERMES_HOME")?,
        _ => return None,
    };
    absolute(&path).then_some(path)
}

fn relative_rollout<'a>(root: &Path, path: &'a str, id: &str) -> Option<&'a str> {
    let path = Path::new(path);
    let relative = path.strip_prefix(root).ok()?;
    if !relative.starts_with("sessions")
        || !relative
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
        || !path.file_name()?.to_str()?.starts_with("rollout-")
        || !path
            .file_name()?
            .to_str()?
            .ends_with(&format!("-{id}.jsonl"))
    {
        return None;
    }
    relative.to_str()
}

impl Launch<'_> {
    fn binding(
        &self,
        current: Option<&str>,
        env: &BTreeMap<String, String>,
    ) -> Option<serde_json::Value> {
        if current != Some(self.generation)
            || uuid::Uuid::parse_str(self.generation).is_err()
            || self.generation.len() != 32
            || matches!(self.provider, "." | "..")
            || self.group.is_empty()
            || self.actor.is_empty()
            || !absolute(self.workspace)
            || (matches!(
                self.runtime,
                ActorRuntime::Codex | ActorRuntime::Claude | ActorRuntime::Antigravity
            ) && uuid::Uuid::parse_str(self.provider).is_err())
            || self.provider.is_empty()
            || self.provider.len() > 256
            || self
                .provider
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\'))
        {
            return None;
        }
        let root = store_root(self.runtime, env)?;
        let rollout = match self.rollout {
            Some(path) if self.runtime == ActorRuntime::Codex => {
                Some(relative_rollout(&root, path, self.provider)?)
            }
            Some(_) => return None,
            None => None,
        };
        let store_id = format!("{:x}", Sha256::digest(root.to_str()?.as_bytes()));
        Some(json!({
            "v":1, "kind":"session_attribution", "group_id": self.group, "actor_id": self.actor,
            "runtime": self.runtime.wire_name(), "generation": self.generation,
            "workspace_path": self.workspace.to_str()?, "store_id":store_id,
            "provider_id": self.provider, "rollout_relative_path":rollout,
            "resumed":self.resumed, "recorded_at":utc_now(),
        }))
    }
}

/// One private file per launch. An existing generation is never overwritten.
fn publish(directory: &Path, generation: &str, value: &serde_json::Value) -> io::Result<()> {
    match std::fs::create_dir(directory) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e),
    }
    if !directory.symlink_metadata()?.is_dir() {
        return Err(io::Error::other("invalid attribution directory"));
    }
    let mut pending = tempfile::NamedTempFile::new_in(directory)?;
    serde_json::to_writer(&mut pending, value).map_err(io::Error::other)?;
    pending.write_all(b"\n")?;
    pending.as_file().sync_all()?;
    pending
        .persist_noclobber(directory.join(format!("{generation}.json")))
        .map_err(|e| e.error)?;
    #[cfg(unix)]
    std::fs::File::open(directory)?.sync_all()?;
    Ok(())
}

pub(crate) fn record(
    home: &HomeLayout,
    group: &str,
    actor: &Actor,
    cwd: &Path,
    session: &AnalystSession,
    current: Option<&str>,
) -> io::Result<()> {
    // Opt in from the service environment, never from an actor's environment.
    let Ok(groups) = std::env::var("CCCC_SESSION_ATTRIBUTION_GROUPS") else {
        return Ok(());
    };
    if !groups.split(',').any(|g| g.trim() == group) || actor.runtime != session.runtime() {
        return Ok(());
    }
    let (resumed, rollout) = session.launch_details();
    let launch = Launch {
        group,
        actor: &actor.id,
        runtime: session.runtime(),
        workspace: cwd,
        generation: session.generation(),
        provider: session.thread_id(),
        resumed,
        rollout,
    };
    let Some(value) = launch.binding(current, &session.tui_environment()) else {
        return Ok(());
    };
    let state = GroupStore::new(home.clone())?.state_dir(group)?;
    publish(
        &state.join("session_attribution"),
        launch.generation,
        &value,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    const FIRST: &str = "00000000000040008000000000000001";
    const SECOND: &str = "00000000000040008000000000000002";
    const ID: &str = "00000000-0000-4000-8000-000000000003";

    fn launch(root: &Path) -> Launch<'_> {
        Launch {
            group: "group",
            actor: "member",
            runtime: ActorRuntime::Codex,
            workspace: root,
            generation: FIRST,
            provider: ID,
            resumed: false,
            rollout: None,
        }
    }

    #[test]
    fn replacement_and_resume_keep_each_generation_and_never_clobber() {
        let temp = tempfile::tempdir().expect("private store");
        let root = temp.path();
        let env = BTreeMap::from([("HOME".to_owned(), root.display().to_string())]);
        let dir = root.join("session_attribution");
        let mut item = launch(root);
        let first = item.binding(Some(FIRST), &env).expect("start");
        publish(&dir, FIRST, &first).expect("save");
        item.generation = SECOND;
        item.resumed = true;
        let second = item.binding(Some(SECOND), &env).expect("resume");
        publish(&dir, SECOND, &second).expect("save");
        assert_eq!(second["provider_id"], first["provider_id"]);
        assert_eq!(second["resumed"], true);
        assert!(item.binding(Some(FIRST), &env).is_none());
        assert!(item.binding(None, &env).is_none());
        item.provider = "00000000-0000-4000-8000-000000000004";
        let conflict = item
            .binding(Some(SECOND), &env)
            .expect("different provider");
        assert!(publish(&dir, SECOND, &conflict).is_err());
        let saved: serde_json::Value =
            cccc_core::fs::read_json(&dir.join(format!("{SECOND}.json"))).expect("saved");
        assert_eq!(saved, second);
        assert_eq!(std::fs::read_dir(dir).expect("history").count(), 2);
    }

    #[test]
    fn only_a_provider_path_under_the_selected_store_is_recorded() {
        let temp = tempfile::tempdir().expect("private store");
        let root = temp.path();
        let env = BTreeMap::from([("CODEX_HOME".to_owned(), root.display().to_string())]);
        let name = format!("rollout-2026-01-02T03-04-05-{ID}.jsonl");
        let relative = Path::new("sessions").join(&name);
        let path = root.join(&relative);
        let mut item = launch(root);
        item.rollout = path.to_str();
        let value = item.binding(Some(FIRST), &env).expect("bound");
        assert_eq!(
            value["rollout_relative_path"],
            relative.to_str().expect("relative")
        );
        assert!(!value.to_string().contains("CODEX_HOME"));
        let outside = root.join("sessions").join("..").join(&name);
        item.rollout = outside.to_str();
        assert!(item.binding(Some(FIRST), &env).is_none());
        item.rollout = path.to_str();
        item.provider = "different";
        assert!(item.binding(Some(FIRST), &env).is_none());
    }

    #[test]
    fn missing_identity_and_unmanaged_adapters_never_bind() {
        let temp = tempfile::tempdir().expect("private store");
        let mut item = launch(temp.path());
        assert!(item.binding(Some(FIRST), &BTreeMap::new()).is_none());
        let env = BTreeMap::from([("HOME".to_owned(), temp.path().display().to_string())]);
        for runtime in [
            ActorRuntime::Claude,
            ActorRuntime::Devin,
            ActorRuntime::Antigravity,
        ] {
            item.runtime = runtime;
            assert!(item.binding(Some(FIRST), &env).is_some());
        }
        item.runtime = ActorRuntime::Custom;
        assert!(item.binding(Some(FIRST), &env).is_none());
        item.runtime = ActorRuntime::Hermes;
        assert!(item.binding(Some(FIRST), &env).is_none());
        item.runtime = ActorRuntime::Claude;
        item.provider = "";
        assert!(item.binding(Some(FIRST), &env).is_none());
    }
}
