//! Main MCP observations live with the session owner, across daemon lifetimes.
//! A new launch never overwrites observations of still-existing native peers.

use super::protocol::{ActorRef, Failure};
use cccc_core::local_sessions::NativeHost;
use cccc_core::owned_mcp::{
    Binding, CaseMcpProfile, ManagedAuthorization, Registration, binding_file,
};
use cccc_core::{GroupDoc, GroupStore, HomeLayout};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const MAX_PROCESSES: usize = 4096;
type Key = (String, String);

#[derive(Default)]
pub(super) struct Registry {
    owner: Option<(HomeLayout, String, String)>,
    launches: BTreeMap<Key, Launch>,
    processes: BTreeMap<String, Process>,
}

struct Launch {
    actor: ActorRef,
    binding: Binding,
    authorization: ManagedAuthorization,
    file: std::path::PathBuf,
    initialized: bool,
    source_controlled: bool,
}

struct Process {
    actor: ActorRef,
    observed: ObservedProcess,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub binding: Binding,
    /// This launch has completed at least one registration. This alone is not
    /// proof that a provider adopted this configuration or has no other MCP.
    pub initialized: bool,
    /// Captured from the actual prepared launch, never from mutable settings.
    #[serde(default)]
    pub source_controlled: Option<bool>,
    pub processes: Vec<ObservedProcess>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ObservedProcess {
    pub native: NativeHost,
    pub report: Registration,
    /// Inaccessible native metadata is retained as unknown, never as exited.
    pub observable: bool,
}

impl Registry {
    pub(super) fn new(home: HomeLayout, owner_id: String, instance: String) -> Self {
        Self {
            owner: Some((home, owner_id, instance)),
            ..Self::default()
        }
    }

    pub(super) fn reserve(
        &mut self,
        actor: &ActorRef,
        group: &GroupDoc,
        source_controlled: bool,
    ) -> Result<(), Failure> {
        self.reserve_launch(actor, group, source_controlled, false)
    }

    pub(super) fn reserve_case_pty(
        &mut self,
        actor: &ActorRef,
        spec: &cccc_runtime::LaunchSpec,
        launch: &cccc_runtime::ActorLaunch,
    ) -> Result<(), Failure> {
        let Some((home, _, _)) = &self.owner else {
            return Ok(());
        };
        let enrolled = GroupStore::new(home.clone())
            .and_then(|store| store.load(&actor.group_id))
            .map_err(|_| {
                Failure::new(
                    "mcp_scope_unavailable",
                    "case Group enrollment is unavailable",
                )
            })?;
        let profile = CaseMcpProfile::from_group(&enrolled)
            .map_err(|error| Failure::new("mcp_scope_unavailable", error.to_string()))?;
        let Some(profile) = profile else {
            return Ok(());
        };
        let configured = enrolled
            .actors
            .iter()
            .find(|configured| {
                configured.id == actor.actor_id
                    && configured.created_at == actor.actor_created_at
                    && configured.enabled
            })
            .filter(|configured| cccc_core::owned_mcp::case_custom_provider(configured).is_some())
            .ok_or_else(|| {
                Failure::new(
                    "mcp_scope_unavailable",
                    "case MCP requires the active direct Codex or Claude Custom Actor",
                )
            })?;
        let provider = cccc_core::owned_mcp::case_custom_provider(configured)
            .expect("filtered direct case provider");
        let command_provider = spec
            .command
            .first()
            .and_then(|program| std::path::Path::new(program).file_stem())
            .and_then(|name| name.to_str());
        if enrolled.generation.trim().is_empty()
            || spec.group_id != actor.group_id
            || spec.actor_id != actor.actor_id
            || spec.runner != cccc_contracts::RunnerKind::Pty
            || launch.runtime != cccc_contracts::ActorRuntime::Custom
            || command_provider != Some(provider)
            || cccc_core::actors::effective_role(&enrolled, &configured.id).is_none()
        {
            return Err(Failure::new(
                "mcp_scope_unavailable",
                "case MCP launch does not match the current host-owned Group and direct provider",
            ));
        }
        self.reserve_launch(actor, &enrolled, false, true)
    }

    fn reserve_launch(
        &mut self,
        actor: &ActorRef,
        group: &GroupDoc,
        source_controlled: bool,
        case_pty: bool,
    ) -> Result<(), Failure> {
        let Some((home, owner_id, instance)) = &self.owner else {
            return Ok(());
        };
        let case_profile = CaseMcpProfile::from_group(group)
            .map_err(|error| Failure::new("mcp_scope_unavailable", error.to_string()))?;
        let authorization_group = if let Some(profile) = case_profile {
            if !case_pty {
                return Err(Failure::new(
                    "mcp_scope_unavailable",
                    "case MCP authorization is available only through the enrolled Custom PTY route",
                ));
            }
            let enrolled = GroupStore::new(home.clone())
                .and_then(|store| store.load(&group.group_id))
                .map_err(|_| {
                    Failure::new(
                        "mcp_scope_unavailable",
                        "case Group enrollment is unavailable",
                    )
                })?;
            if enrolled.generation.trim().is_empty()
                || group.group_id != enrolled.group_id
                || group.generation != enrolled.generation
                || CaseMcpProfile::from_group(&enrolled)
                    .map_err(|error| Failure::new("mcp_scope_unavailable", error.to_string()))?
                    != Some(profile)
            {
                return Err(Failure::new(
                    "mcp_scope_unavailable",
                    "case Group enrollment does not match the current host-owned Group",
                ));
            }
            let configured = enrolled
                .actors
                .iter()
                .find(|configured| {
                    configured.id == actor.actor_id
                        && configured.created_at == actor.actor_created_at
                        && configured.enabled
                })
                .filter(|configured| {
                    cccc_core::owned_mcp::case_custom_provider(configured).is_some()
                })
                .ok_or_else(|| {
                    Failure::new(
                        "mcp_scope_unavailable",
                        "case MCP requires the active direct Codex or Claude Custom Actor",
                    )
                })?;
            if cccc_core::actors::effective_role(&enrolled, &configured.id).is_none() {
                return Err(Failure::new(
                    "mcp_scope_unavailable",
                    "case MCP Actor has no current role",
                ));
            }
            enrolled
        } else {
            if case_pty {
                return Ok(());
            }
            group.clone()
        };
        let binding = Binding {
            owner_id: owner_id.clone(),
            instance: instance.clone(),
            launch_id: uuid::Uuid::new_v4().simple().to_string(),
        };
        let file = binding_file(
            home,
            &authorization_group,
            &actor.actor_id,
            &actor.actor_created_at,
        )
        .map_err(|error| Failure::new("mcp_binding_unavailable", error.to_string()))?;
        // The caller holds the registry mutex until the active launch is in
        // place, so a new peer reading this publication cannot register early.
        cccc_core::fs::write_secret_json(&file, &binding)
            .map_err(|error| Failure::new("mcp_binding_unavailable", error.to_string()))?;
        self.launches.insert(
            key(actor),
            Launch {
                actor: actor.clone(),
                binding,
                authorization: ManagedAuthorization {
                    group_id: authorization_group.group_id.clone(),
                    group_generation: authorization_group.generation.clone(),
                    actor_id: actor.actor_id.clone(),
                    actor_created_at: actor.actor_created_at.clone(),
                    case_profile,
                },
                file,
                initialized: false,
                source_controlled,
            },
        );
        Ok(())
    }

    pub(super) fn file(&self, group: &str, actor: &str) -> Option<std::path::PathBuf> {
        self.launches
            .get(&(group.into(), actor.into()))
            .map(|launch| launch.file.clone())
    }

    pub(super) fn case_file(&self, group: &str, actor: &str) -> Option<std::path::PathBuf> {
        self.launches
            .get(&(group.into(), actor.into()))
            .filter(|launch| launch.authorization.case_profile.is_some())
            .map(|launch| launch.file.clone())
    }

    #[cfg(test)]
    pub(super) fn binding(&self, group: &str, actor: &str) -> Option<Binding> {
        self.launches
            .get(&(group.into(), actor.into()))
            .map(|launch| launch.binding.clone())
    }

    pub(super) fn forget(&mut self, actor: &ActorRef) {
        // Observed peers remain until positive exit evidence, even if Stop or
        // another Start has retired the launch that originally registered them.
        self.launches.remove(&key(actor));
        self.refresh();
    }

    pub(super) fn register(
        &mut self,
        native: NativeHost,
        report: Registration,
    ) -> Result<(), Failure> {
        report
            .validate()
            .map_err(|error| Failure::new("invalid_mcp_registration", error.to_string()))?;
        self.refresh();
        let launch = self
            .launches
            .values_mut()
            .find(|launch| {
                launch.binding.instance == report.instance
                    && launch.binding.launch_id == report.launch_id
            })
            .ok_or_else(|| {
                Failure::new(
                    "mcp_launch_unknown",
                    "the MCP binding is not an active launch of this session owner",
                )
            })?;
        if launch.authorization.case_profile.is_some() {
            require_case_process_owner(&launch.actor, &native)?;
        }
        let native_key = native.key();
        if let Some(previous) = self.processes.get(&native_key) {
            if previous.observed.report != report {
                return Err(Failure::new(
                    "mcp_identity_changed",
                    "this native MCP process already registered another build or launch; restart the member",
                ));
            }
        } else {
            if self.processes.len() >= MAX_PROCESSES {
                return Err(Failure::new(
                    "mcp_capacity",
                    "too many unconfirmed MCP processes; stop unused members before starting another MCP",
                ));
            }
            self.processes.insert(
                native_key,
                Process {
                    actor: launch.actor.clone(),
                    observed: ObservedProcess {
                        native,
                        report,
                        observable: true,
                    },
                },
            );
        }
        launch.initialized = true;
        Ok(())
    }

    pub(super) fn authorize(
        &mut self,
        native: &NativeHost,
        instance: &str,
        launch_id: &str,
    ) -> Result<ManagedAuthorization, Failure> {
        self.refresh();
        let launch = self
            .launches
            .values()
            .find(|launch| {
                launch.binding.instance == instance && launch.binding.launch_id == launch_id
            })
            .ok_or_else(|| {
                Failure::new(
                    "mcp_launch_unknown",
                    "the MCP binding is not an active launch of this session owner",
                )
            })?;
        if launch.authorization.case_profile.is_some() {
            require_case_process_owner(&launch.actor, native)?;
        }
        let process = self.processes.get(&native.key()).ok_or_else(|| {
            Failure::new(
                "mcp_process_unregistered",
                "this MCP process has not registered with its active launch",
            )
        })?;
        if process.observed.native != *native
            || !process.observed.observable
            || process.actor != launch.actor
            || process.observed.report.instance != instance
            || process.observed.report.launch_id != launch_id
        {
            return Err(Failure::new(
                "mcp_binding_mismatch",
                "this MCP process does not own the active binding",
            ));
        }
        Ok(launch.authorization.clone())
    }

    pub(super) fn classify_peer(&mut self, native: &NativeHost) -> Result<bool, Failure> {
        self.refresh();
        let launches = self
            .launches
            .values()
            .filter(|launch| launch.authorization.case_profile.is_some())
            .map(|launch| (launch.actor.clone(), launch.authorization.clone()))
            .collect::<Vec<_>>();
        let mut matched = None;
        for (actor, authorization) in launches {
            if case_process_owner(&actor, native)? {
                if matched.replace(authorization).is_some() {
                    return Err(Failure::new(
                        "mcp_peer_ambiguous",
                        "the MCP peer is a descendant of multiple enrolled case Actors",
                    ));
                }
            }
        }
        Ok(matched.is_some())
    }

    pub(super) fn snapshot(&self, actor: &ActorRef) -> Option<Snapshot> {
        let launch = self.launches.get(&key(actor))?;
        if launch.actor.actor_created_at != actor.actor_created_at {
            return None;
        }
        Some(Snapshot {
            binding: launch.binding.clone(),
            initialized: launch.initialized,
            source_controlled: Some(launch.source_controlled),
            processes: self
                .processes
                .values()
                .filter(|process| {
                    key(&process.actor) == key(actor)
                        && process.actor.actor_created_at == actor.actor_created_at
                })
                .map(|process| process.observed.clone())
                .collect(),
        })
    }

    pub(super) fn refresh(&mut self) {
        self.processes.retain(|_, process| {
            match NativeHost::capture(process.observed.native.pid) {
                Ok(current) if current != process.observed.native => false,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                observation => {
                    process.observed.observable = observation.is_ok();
                    true
                }
            }
        });
    }
}

fn require_case_process_owner(actor: &ActorRef, native: &NativeHost) -> Result<(), Failure> {
    if case_process_owner(actor, native)? {
        Ok(())
    } else {
        Err(Failure::new(
            "mcp_process_unowned",
            "the MCP peer is not a descendant of this active case Actor PTY",
        ))
    }
}

fn case_process_owner(actor: &ActorRef, native: &NativeHost) -> Result<bool, Failure> {
    let mut status = None;
    for _ in 0..40 {
        match cccc_runtime::status(&actor.group_id, &actor.actor_id) {
            Ok(current) => {
                status = Some(current);
                break;
            }
            Err(cccc_runtime::RuntimeError::NotFound(_, _)) => {
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(_) => {
                return Err(Failure::new(
                    "mcp_process_unowned",
                    "the active case Actor PTY identity is unavailable",
                ));
            }
        }
    }
    let status = status.ok_or_else(|| {
        Failure::new(
            "mcp_process_unowned",
            "the active case Actor PTY identity is unavailable",
        )
    })?;
    let owner_pid = status.pid.filter(|_| {
        status.running
            && status.runner == cccc_contracts::RunnerKind::Pty
            && status
                .launch
                .is_some_and(|launch| launch.runtime == cccc_contracts::ActorRuntime::Custom)
    });
    let owner_pid = owner_pid.ok_or_else(|| {
        Failure::new(
            "mcp_process_unowned",
            "the active case Actor is not a running Custom PTY",
        )
    })?;
    let owner = NativeHost::capture(owner_pid).map_err(|_| {
        Failure::new(
            "mcp_process_unowned",
            "the active case Actor PTY identity could not be verified",
        )
    })?;
    let descendant = native.descends_from(&owner).map_err(|_| {
        Failure::new(
            "mcp_process_unowned",
            "the case MCP process ancestry could not be verified",
        )
    })?;
    if !descendant {
        return Ok(false);
    }
    let current = cccc_runtime::status(&actor.group_id, &actor.actor_id).map_err(|_| {
        Failure::new(
            "mcp_process_unowned",
            "the active case Actor PTY identity changed during authorization",
        )
    })?;
    if current.pid != Some(owner_pid)
        || current.started_at != status.started_at
        || !current.running
        || !NativeHost::capture(owner_pid).is_ok_and(|observed| observed == owner)
    {
        return Err(Failure::new(
            "mcp_process_unowned",
            "the MCP peer is not a descendant of this active case Actor PTY",
        ));
    }
    Ok(true)
}

fn key(actor: &ActorRef) -> Key {
    (actor.group_id.clone(), actor.actor_id.clone())
}

#[cfg(test)]
#[path = "mcp_tests.rs"]
mod tests;
