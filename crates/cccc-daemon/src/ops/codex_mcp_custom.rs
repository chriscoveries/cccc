use super::overrides;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;

const REQUIRED_CONTEXT: [&str; 3] = ["CCCC_HOME", "CCCC_GROUP_ID", "CCCC_ACTOR_ID"];
const BINDING_ENV: &str = cccc_core::owned_mcp::BINDING_FILE_ENV;
const PROTECTED_ENV: [&str; 4] = ["CCCC_HOME", "CCCC_GROUP_ID", "CCCC_ACTOR_ID", BINDING_ENV];

#[derive(Default)]
struct ExplicitConfig {
    has_cccc_server: bool,
    enabled: Option<bool>,
    env_vars: Option<Vec<String>>,
    protected_env: BTreeMap<String, String>,
}

/// Adds the CCCC context allowlist to an explicitly configured direct-Codex
/// custom launch. The owner calls again after reserving an opted-in binding.
pub(crate) fn configure_custom_codex_mcp_env_vars(
    command: &mut Vec<String>,
    environment: &BTreeMap<String, String>,
    binding_is_owner_supplied: bool,
) -> io::Result<bool> {
    if !direct_codex_command(command) {
        return Ok(false);
    }

    let mut config = parse_explicit_config(command)?;
    if !config.has_cccc_server || config.enabled == Some(false) {
        return Ok(false);
    }

    for name in REQUIRED_CONTEXT {
        if environment.get(name).is_none_or(|value| value.is_empty()) {
            return Err(missing_context());
        }
    }
    if binding_is_owner_supplied
        && environment
            .get(BINDING_ENV)
            .is_none_or(|value| value.is_empty())
    {
        return Err(missing_binding());
    }

    for (name, value) in config.protected_env {
        if name == BINDING_ENV && !binding_is_owner_supplied {
            return Err(conflicting_context());
        }
        let Some(expected) = environment.get(&name) else {
            return Err(conflicting_context());
        };
        if value.as_str() != expected.as_str() {
            return Err(conflicting_context());
        }
    }

    let mut env_vars = config.env_vars.take().unwrap_or_default();
    // A caller-supplied path is not a session-owner binding. Only the owner
    // may cause Codex to forward this name to the MCP child.
    if !binding_is_owner_supplied {
        env_vars.retain(|name| name != BINDING_ENV);
    }
    for name in REQUIRED_CONTEXT {
        push_unique(&mut env_vars, name);
    }
    if binding_is_owner_supplied {
        push_unique(&mut env_vars, BINDING_ENV);
    }

    let value =
        serde_json::to_string(&env_vars).expect("MCP environment variable names are JSON strings");
    overrides::insert_before_prompt_tail(
        command,
        ["-c".into(), format!("mcp_servers.cccc.env_vars={value}")],
    );
    Ok(true)
}

fn direct_codex_command(command: &[String]) -> bool {
    command
        .first()
        .and_then(|program| {
            Path::new(program)
                .file_name()
                .and_then(|name| name.to_str())
        })
        .is_some_and(|name| {
            name.eq_ignore_ascii_case("codex") || name.eq_ignore_ascii_case("codex.exe")
        })
}

fn parse_explicit_config(command: &[String]) -> io::Result<ExplicitConfig> {
    let stop = command
        .iter()
        .position(|argument| argument == "--")
        .unwrap_or(command.len());
    let mut config = ExplicitConfig::default();
    let mut index = 1;
    while index < stop {
        match command[index].as_str() {
            "-c" | "--config" => {
                let Some(value) = command.get(index + 1).filter(|_| index + 1 < stop) else {
                    return Err(invalid_config());
                };
                apply_config_value(&mut config, value)?;
                index += 2;
            }
            argument if argument.starts_with("--config=") => {
                apply_config_value(&mut config, argument.trim_start_matches("--config="))?;
                index += 1;
            }
            _ => index += 1,
        }
    }
    Ok(config)
}

fn apply_config_value(config: &mut ExplicitConfig, raw: &str) -> io::Result<()> {
    let Some((key, raw_value)) = raw.split_once('=') else {
        return Ok(());
    };
    let key = key.trim();
    let raw_value = raw_value.trim();
    if key == "mcp_servers.cccc" {
        config.has_cccc_server = true;
        let value = parse_toml_value(raw_value)?;
        let table = value.as_table().ok_or_else(invalid_config)?;
        apply_server_table(config, table)?;
        return Ok(());
    }
    if key == "mcp_servers.cccc.enabled" {
        config.has_cccc_server = true;
        config.enabled = Some(
            parse_toml_value(raw_value)?
                .as_bool()
                .ok_or_else(invalid_config)?,
        );
        return Ok(());
    }
    if key == "mcp_servers.cccc.env_vars" {
        config.has_cccc_server = true;
        config.env_vars = Some(parse_env_vars(raw_value)?);
        return Ok(());
    }
    if key == "mcp_servers.cccc.env" {
        config.has_cccc_server = true;
        let value = parse_toml_value(raw_value)?;
        let table = value.as_table().ok_or_else(invalid_config)?;
        apply_protected_env(config, table)?;
        return Ok(());
    }
    if let Some(name) = key.strip_prefix("mcp_servers.cccc.env.") {
        config.has_cccc_server = true;
        if PROTECTED_ENV.contains(&name) {
            let value = parse_toml_value(raw_value)?;
            config.protected_env.insert(
                name.to_owned(),
                value.as_str().ok_or_else(invalid_config)?.to_owned(),
            );
        }
    } else if key.starts_with("mcp_servers.cccc.") {
        config.has_cccc_server = true;
    }
    Ok(())
}

fn apply_server_table(
    config: &mut ExplicitConfig,
    table: &toml::map::Map<String, toml::Value>,
) -> io::Result<()> {
    if let Some(enabled) = table.get("enabled") {
        config.enabled = Some(enabled.as_bool().ok_or_else(invalid_config)?);
    }
    if let Some(env_vars) = table.get("env_vars") {
        config.env_vars = Some(value_env_vars(env_vars)?);
    }
    if let Some(environment) = table.get("env") {
        let environment = environment.as_table().ok_or_else(invalid_config)?;
        apply_protected_env(config, environment)?;
    }
    Ok(())
}

fn apply_protected_env(
    config: &mut ExplicitConfig,
    table: &toml::map::Map<String, toml::Value>,
) -> io::Result<()> {
    for name in PROTECTED_ENV {
        if let Some(value) = table.get(name) {
            config.protected_env.insert(
                name.to_owned(),
                value.as_str().ok_or_else(invalid_config)?.to_owned(),
            );
        }
    }
    Ok(())
}

fn parse_env_vars(raw: &str) -> io::Result<Vec<String>> {
    value_env_vars(&parse_toml_value(raw)?)
}

fn value_env_vars(value: &toml::Value) -> io::Result<Vec<String>> {
    value
        .as_array()
        .ok_or_else(invalid_config)?
        .iter()
        .map(|name| name.as_str().map(str::to_owned).ok_or_else(invalid_config))
        .collect()
}

fn parse_toml_value(raw: &str) -> io::Result<toml::Value> {
    let document = format!("value = {raw}");
    toml::from_str::<toml::Value>(&document)
        .ok()
        .and_then(|document| document.get("value").cloned())
        .ok_or_else(invalid_config)
}

fn push_unique(values: &mut Vec<String>, value: &str) {
    if !values.iter().any(|existing| existing == value) {
        values.push(value.to_owned());
    }
}

fn invalid_config() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "Custom Codex CCCC MCP configuration is ambiguous",
    )
}

fn missing_context() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "Custom Codex CCCC MCP launch is missing its actor context",
    )
}

fn missing_binding() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "Custom Codex CCCC MCP launch is missing its owner binding",
    )
}

fn conflicting_context() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Custom Codex CCCC MCP config conflicts with the enrolled actor context",
    )
}
