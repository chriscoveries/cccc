use cccc_core::HomeLayout;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;

#[path = "codex_mcp_launcher.rs"]
mod launcher;
pub(crate) use launcher::{configure_actor_cli, resolve_cccc_executable};
#[path = "codex_mcp_overrides.rs"]
mod overrides;
use overrides::{append_global_user_mcp_overrides, append_mcp_overrides};

pub(crate) fn configure_mcp_only(
    home: &HomeLayout,
    group_id: &str,
    actor_id: &str,
    command: &mut Vec<String>,
    env: &mut BTreeMap<String, String>,
) -> io::Result<()> {
    let binding_file = crate::session_owner::mcp_binding_file(group_id, actor_id)
        .ok_or_else(missing_actor_binding)?;
    cccc_core::owned_mcp::Binding::read_file(&binding_file).map_err(|_| missing_actor_binding())?;
    let executable = configure_actor_cli(env).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "CCCC executable is unavailable for Codex Actor MCP binding",
        )
    })?;
    configure_actor_mcp(
        command,
        env,
        home.root(),
        &executable,
        group_id,
        actor_id,
        Some(&binding_file),
    )?;
    Ok(())
}

fn configure_actor_mcp(
    command: &mut Vec<String>,
    env: &mut BTreeMap<String, String>,
    home: &Path,
    executable: &Path,
    group_id: &str,
    actor_id: &str,
    binding_file: Option<&Path>,
) -> io::Result<()> {
    let binding_file = binding_file.ok_or_else(missing_actor_binding)?;
    append_mcp_overrides(
        command,
        home,
        executable,
        group_id,
        actor_id,
        binding_file,
    );
    env.insert("CCCC_HOME".into(), home.to_string_lossy().into_owned());
    env.insert("CCCC_GROUP_ID".into(), group_id.into());
    env.insert("CCCC_ACTOR_ID".into(), actor_id.into());
    env.insert(
        cccc_core::owned_mcp::BINDING_FILE_ENV.into(),
        binding_file.to_string_lossy().into_owned(),
    );
    Ok(())
}

fn missing_actor_binding() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "managed Codex Actor has no valid CCCC MCP binding",
    )
}

pub(crate) fn configure_global_user_mcp(
    home: &HomeLayout,
    command: &mut Vec<String>,
    env: &mut BTreeMap<String, String>,
) -> bool {
    let Some(executable) = configure_actor_cli(env) else {
        return false;
    };
    append_global_user_mcp_overrides(command, home.root(), &executable);
    if let Some(origin) = env.get(cccc_core::voice_notifications::ORIGIN_ENV) {
        let index = command
            .iter()
            .position(|arg| arg == "app-server")
            .unwrap_or(command.len());
        command.splice(
            index..index,
            [
                "-c".into(),
                format!(
                    "mcp_servers.cccc.env.CCCC_VOICE_ORIGIN={}",
                    serde_json::to_string(origin).expect("origin string")
                ),
            ],
        );
    }
    env.insert(
        "CCCC_HOME".into(),
        home.root().to_string_lossy().into_owned(),
    );
    env.insert("CCCC_GROUP_ID".into(), String::new());
    env.insert("CCCC_ACTOR_ID".into(), "user".into());
    env.insert("CCCC_MCP_TOOL_PROFILE".into(), "full".into());
    true
}

#[cfg(test)]
#[path = "codex_mcp_tests.rs"]
mod tests;
