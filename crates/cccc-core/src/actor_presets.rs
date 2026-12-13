//! Host-declared launch templates. Resolve them once, when an actor is added.
//! Unlike a linked profile, a preset does not control subsequent edits.
use crate::{HomeLayout, actors};
use cccc_contracts::{Actor, ActorRuntime};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorPresets {
    v: u32,
    default: Option<String>,
    presets: BTreeMap<String, Preset>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preset {
    runtime: ActorRuntime,
    command: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

impl ActorPresets {
    pub fn load(home: &HomeLayout) -> io::Result<Self> {
        let path = home.root().join("actor-presets.toml");
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        // Do not echo configuration lines into an API error.
        let config: Self =
            toml::from_str(&text).map_err(|_| io::Error::other("invalid actor-presets.toml"))?;
        if config.v != 1
            || config
                .default
                .as_ref()
                .is_some_and(|id| !config.presets.contains_key(id))
        {
            return Err(io::Error::other("invalid actor preset version or default"));
        }
        for (name, preset) in &config.presets {
            if name.trim().is_empty()
                || name.trim() != name
                || preset.runtime.is_web_model()
                || preset.runtime.is_retired()
                || preset
                    .command
                    .first()
                    .is_none_or(|part| part.trim().is_empty())
                || preset
                    .env
                    .keys()
                    .any(|key| key.is_empty() || key.contains(['=', '\0']))
            {
                return Err(io::Error::other(
                    "invalid actor preset name, runtime, command or environment",
                ));
            }
        }
        Ok(config)
    }

    /// The picker needs only labels and runtimes. Commands and environment
    /// values are resolved on the daemon using the final, validated actor ID.
    pub fn choices(&self) -> Option<Value> {
        if self.presets.is_empty() {
            return None;
        }
        let items: Vec<_> = self
            .presets
            .iter()
            .map(|(name, preset)| json!({"name":name, "runtime":preset.runtime}))
            .collect();
        Some(json!({"default":self.default, "items":items}))
    }

    pub fn apply(&self, actor: &mut Actor, requested: Option<&str>) -> io::Result<()> {
        let Some(name) = requested.or(self.default.as_deref()) else {
            return Ok(());
        };
        let preset = self
            .presets
            .get(name)
            .ok_or_else(|| io::Error::other("unknown actor preset"))?;
        let id = actors::validate_actor_id(&actor.id)?;
        let expand = |value: &str| value.replace("{id}", &id);
        actor.runtime = preset.runtime;
        actor.command = preset.command.iter().map(|arg| expand(arg)).collect();
        for (key, value) in &preset.env {
            actor
                .env
                .entry(key.clone())
                .or_insert_with(|| expand(value));
        }
        Ok(())
    }
}
