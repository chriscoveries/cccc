use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use cccc_client::DaemonClient;
use cccc_core::HomeLayout;
use cccc_core::upgrade::{
    HoldState, RollbackLatch, UpgradePaths, UpgradeRecord, check_apply_blocked, sha256_file,
    sha256_hex, write_atomic_fsync, write_atomic_fsync_preserving_mode, write_last_record,
    write_recovery_hold, write_rollback_latch,
};
use cccc_daemon::DetachedDaemon;
use cccc_daemon::session_owner::{AgentIdentity, ShutdownMode, ShutdownReport};
use chrono::Utc;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::commands::common::call;
use crate::daemon_lifecycle::{self, Receipt, StopIntent};
use crate::upgrade::release::{
    ReleaseFetcher, check_release, compare_versions, fetch_and_verify_release,
    fetch_and_verify_release_with_min_version,
};
use crate::upgrade::systemd::{
    SystemdControl, SystemdUnitInfo, cancel_queued_stop_or_restart_jobs,
};

pub const EXIT_OK: i32 = 0;
pub const EXIT_FAIL: i32 = 1;
pub const EXIT_DEFERRED_OR_HELD: i32 = 10;
pub const EXIT_ROLLED_BACK: i32 = 20;

const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpgradeMode {
    Check,
    DryRun,
    Apply,
}

impl UpgradeMode {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Check => "check",
            Self::DryRun => "dry_run",
            Self::Apply => "apply",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpgradeRequest {
    pub mode: UpgradeMode,
    pub repo: String,
    pub channel: String,
    pub requested_tag: Option<String>,
    pub os: String,
    pub arch: String,
    pub force_same_version: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeOutcome {
    pub exit_code: i32,
    pub attempt_id: String,
    pub mode: String,
    pub status: String,
    pub from_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post_pid: Option<u32>,
    #[serde(default)]
    pub preserved_agents: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub systemd_unit: Option<String>,
    #[serde(default)]
    pub cancelled_jobs: Vec<String>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonSnapshot {
    pub pid: u32,
    pub exe_path: PathBuf,
    pub binary_sha256: String,
    pub version: String,
    pub running_agents: Vec<String>,
    pub running_identities: Vec<AgentIdentity>,
}

fn agent_label(id: &AgentIdentity) -> String {
    format!("{}/{}", id.group_id, id.actor_id)
}

pub trait DaemonOps: Send + Sync {
    fn snapshot(&self) -> Result<DaemonSnapshot>;
    fn stop_preserving_agents(&self, expected_pid: u32) -> Result<ShutdownReport>;
    fn start_daemon(&self, exe_path: &Path) -> Result<()>;
    fn wait_for_ready(&self, previous_pid: u32, timeout: Duration) -> Result<DaemonSnapshot>;
    fn broadcast_notice(&self, kind: &str, title: &str, message: &str) -> Result<()>;
}

pub struct LiveDaemonOps {
    home: HomeLayout,
    handle: tokio::runtime::Handle,
}

impl LiveDaemonOps {
    #[must_use]
    pub fn new(home: HomeLayout, handle: tokio::runtime::Handle) -> Self {
        Self { home, handle }
    }

    fn client(&self) -> DaemonClient {
        DaemonClient::new(self.home.clone())
    }

    fn resolve_daemon_exe(pid: u32) -> Result<PathBuf> {
        #[cfg(target_os = "linux")]
        {
            let proc_exe = format!("/proc/{pid}/exe");
            let path = fs::read_link(&proc_exe)
                .with_context(|| format!("failed to read symlink {proc_exe}"))?;
            let raw = path.to_string_lossy();
            if let Some(stripped) = raw.strip_suffix(" (deleted)") {
                return Ok(PathBuf::from(stripped));
            }
            Ok(path)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            std::env::current_exe().context("failed to resolve current cccc executable path")
        }
    }

    fn hash_running_daemon_exe(pid: u32, fallback_path: &Path) -> Result<String> {
        #[cfg(target_os = "linux")]
        {
            let _ = fallback_path;
            let proc_exe = PathBuf::from(format!("/proc/{pid}/exe"));
            sha256_file(&proc_exe).with_context(|| {
                format!("failed to hash running daemon image {}", proc_exe.display())
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            sha256_file(fallback_path).with_context(|| {
                format!("failed to hash daemon binary {}", fallback_path.display())
            })
        }
    }

    async fn list_running_identities_async(client: &DaemonClient) -> Result<Vec<AgentIdentity>> {
        let groups_resp = call(client, "groups", json!({}))
            .await
            .context("failed to query groups for actor inventory")?;
        if !groups_resp.ok {
            bail!("groups RPC returned ok=false during actor inventory");
        }
        let groups = groups_resp
            .result
            .get("groups")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow::anyhow!("groups RPC response missing `groups` array"))?;

        let mut identities = Vec::new();
        for group in groups {
            let group_id = group
                .get("group_id")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("group entry missing string `group_id`"))?;
            let actors_resp = call(
                client,
                "actor_list",
                json!({ "group_id": group_id, "include_unread": false }),
            )
            .await
            .with_context(|| format!("failed to query actor_list for group {group_id}"))?;
            if !actors_resp.ok {
                bail!("actor_list RPC returned ok=false for group {group_id}");
            }
            let actors = actors_resp
                .result
                .get("actors")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "actor_list response for group {group_id} missing `actors` array"
                    )
                })?;
            for actor in actors {
                let running = actor
                    .get("running")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        anyhow::anyhow!("actor entry in group {group_id} missing bool `running`")
                    })?;
                if !running {
                    continue;
                }
                let actor_id = actor.get("id").and_then(Value::as_str).ok_or_else(|| {
                    anyhow::anyhow!("running actor in group {group_id} missing string `id`")
                })?;
                let actor_created_at = actor
                    .get("created_at")
                    .or_else(|| actor.get("actor_created_at"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "running actor {group_id}/{actor_id} missing `created_at` identity field"
                        )
                    })?;
                identities.push(AgentIdentity {
                    group_id: group_id.to_owned(),
                    actor_id: actor_id.to_owned(),
                    actor_created_at: actor_created_at.to_owned(),
                    generation: None,
                    owner_id: None,
                });
            }
        }
        identities.sort_by(|a, b| {
            (&a.group_id, &a.actor_id, &a.actor_created_at).cmp(&(
                &b.group_id,
                &b.actor_id,
                &b.actor_created_at,
            ))
        });
        Ok(identities)
    }
}

impl DaemonOps for LiveDaemonOps {
    fn snapshot(&self) -> Result<DaemonSnapshot> {
        let client = self.client();
        self.handle.block_on(async {
            let ping = call(&client, "ping", json!({})).await?;
            if !ping.ok {
                bail!("daemon ping returned error");
            }
            let pid = ping
                .result
                .get("pid")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("daemon ping did not return pid"))?;
            let version = ping
                .result
                .get("version")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| anyhow::anyhow!("daemon ping did not return version"))?
                .to_owned();
            let exe_path = Self::resolve_daemon_exe(pid)?;
            let binary_sha256 = Self::hash_running_daemon_exe(pid, &exe_path)?;
            let running_identities = Self::list_running_identities_async(&client).await?;
            let running_agents = running_identities.iter().map(agent_label).collect();
            Ok(DaemonSnapshot {
                pid,
                exe_path,
                binary_sha256,
                version,
                running_agents,
                running_identities,
            })
        })
    }

    fn stop_preserving_agents(&self, expected_pid: u32) -> Result<ShutdownReport> {
        let client = self.client();
        let home = self.home.clone();
        self.handle.block_on(async {
            let (response, receipt) = daemon_lifecycle::stop_for_user_with_expected_pid(
                &client,
                &home,
                StopIntent::KeepAgents,
                Some(expected_pid),
            )
            .await?;
            if !response.ok {
                let detail = response
                    .error
                    .as_ref()
                    .map(|e| format!("{}: {}", e.code, e.message))
                    .unwrap_or_else(|| "unknown daemon stop error".to_owned());
                bail!("keep-agents daemon stop failed: {detail}");
            }
            match receipt {
                Receipt::Confirmed(report) => {
                    if report.daemon_pid != expected_pid {
                        bail!(
                            "keep-agents receipt daemon_pid mismatch: expected {expected_pid}, got {}",
                            report.daemon_pid
                        );
                    }
                    Ok(report)
                }
                Receipt::Missing => {
                    bail!("keep-agents daemon stop did not produce a confirmed shutdown receipt")
                }
                Receipt::NotSupported => {
                    bail!("running daemon does not support confirmed keep-agents shutdown receipts")
                }
                Receipt::WithoutDaemon(_) => {
                    bail!("keep-agents daemon stop unexpectedly observed no running daemon")
                }
            }
        })
    }

    fn start_daemon(&self, exe_path: &Path) -> Result<()> {
        let home = self.home.clone();
        let exe = exe_path.to_path_buf();
        self.handle.block_on(async {
            let _ = DetachedDaemon::new(exe, ["daemon", "run"])
                .start(&home)
                .await?;
            Ok(())
        })
    }

    fn wait_for_ready(&self, previous_pid: u32, timeout: Duration) -> Result<DaemonSnapshot> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(snap) = self.snapshot()
                && snap.pid != previous_pid
            {
                return Ok(snap);
            }
            if Instant::now() >= deadline {
                // Return the latest snapshot if reachable so caller can report stale PID clearly.
                if let Ok(snap) = self.snapshot() {
                    return Ok(snap);
                }
                bail!(
                    "timed out after {}s waiting for restarted daemon to answer",
                    timeout.as_secs()
                );
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    fn broadcast_notice(&self, kind: &str, title: &str, message: &str) -> Result<()> {
        let client = self.client();
        let kind = kind.to_owned();
        let title = title.to_owned();
        let message = message.to_owned();
        self.handle.block_on(async {
            let groups_resp = call(&client, "groups", json!({})).await?;
            if !groups_resp.ok {
                return Ok(());
            }
            let Some(groups) = groups_resp.result.get("groups").and_then(Value::as_array) else {
                return Ok(());
            };
            for group in groups {
                let Some(group_id) = group.get("group_id").and_then(Value::as_str) else {
                    continue;
                };
                let _ = call(
                    &client,
                    "system_notify",
                    json!({
                        "group_id": group_id,
                        "by": "system",
                        "kind": kind,
                        "title": title,
                        "message": message,
                        "to": ["@all"],
                    }),
                )
                .await;
            }
            Ok(())
        })
    }
}

pub struct UpgradeEngine<'a> {
    paths: UpgradePaths,
    fetcher: &'a dyn ReleaseFetcher,
    daemon: &'a dyn DaemonOps,
    systemd: &'a dyn SystemdControl,
    ready_timeout: Duration,
}

impl<'a> UpgradeEngine<'a> {
    #[must_use]
    pub fn new(
        paths: UpgradePaths,
        fetcher: &'a dyn ReleaseFetcher,
        daemon: &'a dyn DaemonOps,
        systemd: &'a dyn SystemdControl,
    ) -> Self {
        Self {
            paths,
            fetcher,
            daemon,
            systemd,
            ready_timeout: DEFAULT_READY_TIMEOUT,
        }
    }

    #[must_use]
    pub fn with_ready_timeout(mut self, timeout: Duration) -> Self {
        self.ready_timeout = timeout;
        self
    }

    pub fn run(&self, req: &UpgradeRequest) -> UpgradeOutcome {
        let attempt_id = uuid::Uuid::new_v4().to_string();
        match req.mode {
            UpgradeMode::Check => self.run_check(&attempt_id, req),
            UpgradeMode::DryRun => self.run_dry_run(&attempt_id, req),
            UpgradeMode::Apply => self.run_apply(&attempt_id, req),
        }
    }

    fn run_check(&self, attempt_id: &str, req: &UpgradeRequest) -> UpgradeOutcome {
        let pre = match self.daemon.snapshot() {
            Ok(snap) => snap,
            Err(err) => {
                return UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: "unknown".to_owned(),
                    target_version: None,
                    asset_name: None,
                    asset_sha256: None,
                    pre_pid: None,
                    post_pid: None,
                    preserved_agents: Vec::new(),
                    systemd_unit: None,
                    cancelled_jobs: Vec::new(),
                    message: format!("cannot determine live daemon version: {err}"),
                };
            }
        };
        let from_version = pre.version.clone();
        let pre_pid = Some(pre.pid);
        match check_release(
            self.fetcher,
            &req.repo,
            &req.channel,
            req.requested_tag.as_deref(),
            &req.os,
            &req.arch,
        ) {
            Ok(candidate) => match compare_versions(&from_version, &candidate.version) {
                Ok(std::cmp::Ordering::Less) => UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: from_version.clone(),
                    target_version: Some(candidate.version.clone()),
                    asset_name: Some(candidate.asset_name.clone()),
                    asset_sha256: None,
                    pre_pid,
                    post_pid: None,
                    preserved_agents: Vec::new(),
                    systemd_unit: None,
                    cancelled_jobs: Vec::new(),
                    message: format!(
                        "refusing downgrade: target version {} is older than live version {from_version}",
                        candidate.version
                    ),
                },
                Ok(ordering) => {
                    let up_to_date = ordering == std::cmp::Ordering::Equal;
                    UpgradeOutcome {
                        exit_code: EXIT_OK,
                        attempt_id: attempt_id.to_owned(),
                        mode: req.mode.as_str().to_owned(),
                        status: if up_to_date {
                            "up_to_date".to_owned()
                        } else {
                            "available".to_owned()
                        },
                        from_version: from_version.clone(),
                        target_version: Some(candidate.version.clone()),
                        asset_name: Some(candidate.asset_name.clone()),
                        asset_sha256: None,
                        pre_pid,
                        post_pid: None,
                        preserved_agents: Vec::new(),
                        systemd_unit: None,
                        cancelled_jobs: Vec::new(),
                        message: if up_to_date {
                            format!("already running version {from_version}")
                        } else {
                            format!(
                                "upgrade available: {from_version} -> {} (asset {})",
                                candidate.version, candidate.asset_name
                            )
                        },
                    }
                }
                Err(err) => UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version,
                    target_version: Some(candidate.version),
                    asset_name: Some(candidate.asset_name),
                    asset_sha256: None,
                    pre_pid,
                    post_pid: None,
                    preserved_agents: Vec::new(),
                    systemd_unit: None,
                    cancelled_jobs: Vec::new(),
                    message: format!("failed to compare versions: {err}"),
                },
            },
            Err(err) => UpgradeOutcome {
                exit_code: EXIT_FAIL,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "failed".to_owned(),
                from_version,
                target_version: None,
                asset_name: None,
                asset_sha256: None,
                pre_pid,
                post_pid: None,
                preserved_agents: Vec::new(),
                systemd_unit: None,
                cancelled_jobs: Vec::new(),
                message: format!("upgrade check failed: {err}"),
            },
        }
    }

    fn run_dry_run(&self, attempt_id: &str, req: &UpgradeRequest) -> UpgradeOutcome {
        let pre = self.daemon.snapshot().ok();
        let from_version = pre
            .as_ref()
            .map(|s| s.version.clone())
            .unwrap_or_else(|| crate::PRODUCT_VERSION.to_owned());
        let pre_pid = pre.as_ref().map(|s| s.pid);
        let systemd_unit = pre_pid.and_then(|pid| self.systemd.detect_unit(pid));

        if let Some(reason) = check_apply_blocked(&self.paths) {
            return UpgradeOutcome {
                exit_code: EXIT_DEFERRED_OR_HELD,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "held".to_owned(),
                from_version,
                target_version: None,
                asset_name: None,
                asset_sha256: None,
                pre_pid,
                post_pid: None,
                preserved_agents: pre.map(|s| s.running_agents).unwrap_or_default(),
                systemd_unit,
                cancelled_jobs: Vec::new(),
                message: reason,
            };
        }

        match fetch_and_verify_release(
            self.fetcher,
            &req.repo,
            &req.channel,
            req.requested_tag.as_deref(),
            &req.os,
            &req.arch,
        ) {
            Ok(verified) => UpgradeOutcome {
                exit_code: EXIT_OK,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "dry_run".to_owned(),
                from_version,
                target_version: Some(verified.version.clone()),
                asset_name: Some(verified.asset_name.clone()),
                asset_sha256: Some(verified.asset_sha256.clone()),
                pre_pid,
                post_pid: None,
                preserved_agents: pre.map(|s| s.running_agents).unwrap_or_default(),
                systemd_unit,
                cancelled_jobs: Vec::new(),
                message: format!(
                    "dry-run verified {} ({}, sha256={}); no files modified",
                    verified.version, verified.asset_name, verified.asset_sha256
                ),
            },
            Err(err) => UpgradeOutcome {
                exit_code: EXIT_FAIL,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "failed".to_owned(),
                from_version,
                target_version: None,
                asset_name: None,
                asset_sha256: None,
                pre_pid,
                post_pid: None,
                preserved_agents: Vec::new(),
                systemd_unit,
                cancelled_jobs: Vec::new(),
                message: format!("dry-run verification failed: {err}"),
            },
        }
    }

    fn run_apply(&self, attempt_id: &str, req: &UpgradeRequest) -> UpgradeOutcome {
        if let Err(err) = self.paths.ensure_dirs() {
            return self.simple_failure(
                attempt_id,
                req,
                crate::PRODUCT_VERSION.to_owned(),
                format!("failed to prepare upgrade directories: {err}"),
            );
        }

        // 1. Acquire exclusive upgrade lock.
        let lock_file = match OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&self.paths.lock_file)
        {
            Ok(f) => f,
            Err(err) => {
                return self.simple_failure(
                    attempt_id,
                    req,
                    crate::PRODUCT_VERSION.to_owned(),
                    format!("failed to open upgrade lock file: {err}"),
                );
            }
        };
        if let Err(err) = lock_file.try_lock_exclusive() {
            if err.kind() == std::io::ErrorKind::WouldBlock
                || err.raw_os_error() == fs2::lock_contended_error().raw_os_error()
            {
                return UpgradeOutcome {
                    exit_code: EXIT_DEFERRED_OR_HELD,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "held".to_owned(),
                    from_version: crate::PRODUCT_VERSION.to_owned(),
                    target_version: None,
                    asset_name: None,
                    asset_sha256: None,
                    pre_pid: None,
                    post_pid: None,
                    preserved_agents: Vec::new(),
                    systemd_unit: None,
                    cancelled_jobs: Vec::new(),
                    message: "another upgrade attempt already holds upgrade.lock".to_owned(),
                };
            }
            return self.simple_failure(
                attempt_id,
                req,
                crate::PRODUCT_VERSION.to_owned(),
                format!("failed to acquire upgrade lock: {err}"),
            );
        }
        let _lock_guard = lock_file;

        // 2. Check hold / recovery-hold / rollback-latch before apply.
        if let Some(reason) = check_apply_blocked(&self.paths) {
            let mut outcome = UpgradeOutcome {
                exit_code: EXIT_DEFERRED_OR_HELD,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "held".to_owned(),
                from_version: crate::PRODUCT_VERSION.to_owned(),
                target_version: None,
                asset_name: None,
                asset_sha256: None,
                pre_pid: None,
                post_pid: None,
                preserved_agents: Vec::new(),
                systemd_unit: None,
                cancelled_jobs: Vec::new(),
                message: reason,
            };
            self.persist_record(&mut outcome);
            return outcome;
        }

        // 3. Snapshot live daemon.
        let pre = match self.daemon.snapshot() {
            Ok(snap) => snap,
            Err(err) => {
                let mut outcome = self.simple_failure(
                    attempt_id,
                    req,
                    crate::PRODUCT_VERSION.to_owned(),
                    format!("failed to snapshot running daemon: {err}"),
                );
                self.persist_record(&mut outcome);
                return outcome;
            }
        };

        // 4. Detect systemd unit (never calling systemctl stop).
        let systemd_unit = self.systemd.detect_unit(pre.pid);
        let unit_info: Option<SystemdUnitInfo> = systemd_unit
            .as_deref()
            .and_then(|unit| self.systemd.inspect_unit(unit).ok());
        let caller_inside_unit = systemd_unit
            .as_deref()
            .is_some_and(|unit| self.systemd.caller_in_unit(unit));

        if caller_inside_unit {
            let unit_label = systemd_unit.as_deref().unwrap_or("unknown");
            let detail = match unit_info.as_ref() {
                Some(info) if info.is_restart_always_control_group() => format!(
                    "refusing in-place apply inside systemd unit {unit_label} (Restart={}, KillMode={}): stopping the daemon would terminate the updater; run `cccc upgrade --apply` from outside the unit cgroup",
                    info.restart_policy, info.kill_mode
                ),
                Some(info) => format!(
                    "refusing in-place apply inside systemd unit {unit_label} (Restart={}, KillMode={}): run `cccc upgrade --apply` from outside the unit cgroup",
                    info.restart_policy, info.kill_mode
                ),
                None => format!(
                    "refusing in-place apply inside systemd unit {unit_label} (unit properties unavailable; failing closed against KillMode=control-group)"
                ),
            };
            let mut outcome = UpgradeOutcome {
                exit_code: EXIT_DEFERRED_OR_HELD,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "held".to_owned(),
                from_version: pre.version.clone(),
                target_version: None,
                asset_name: None,
                asset_sha256: None,
                pre_pid: Some(pre.pid),
                post_pid: None,
                preserved_agents: pre.running_agents.clone(),
                systemd_unit,
                cancelled_jobs: Vec::new(),
                message: detail,
            };
            self.persist_record(&mut outcome);
            return outcome;
        }

        // 5. Fetch & verify release BEFORE touching disk (refusing downgrades).
        let verified = match fetch_and_verify_release_with_min_version(
            self.fetcher,
            &req.repo,
            &req.channel,
            req.requested_tag.as_deref(),
            &req.os,
            &req.arch,
            Some(&pre.version),
        ) {
            Ok(v) => v,
            Err(err) => {
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: None,
                    asset_name: None,
                    asset_sha256: None,
                    pre_pid: Some(pre.pid),
                    post_pid: None,
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: Vec::new(),
                    message: format!("release verification failed (binary untouched): {err}"),
                };
                self.persist_record(&mut outcome);
                return outcome;
            }
        };

        match compare_versions(&pre.version, &verified.version) {
            Ok(std::cmp::Ordering::Less) => {
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: Some(pre.pid),
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: Vec::new(),
                    message: format!(
                        "refusing downgrade: target version {} is older than live daemon version {}",
                        verified.version, pre.version
                    ),
                };
                self.persist_record(&mut outcome);
                return outcome;
            }
            Ok(std::cmp::Ordering::Equal) if !req.force_same_version => {
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_OK,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "up_to_date".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: Some(pre.pid),
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: Vec::new(),
                    message: format!("already running version {}", pre.version),
                };
                self.persist_record(&mut outcome);
                return outcome;
            }
            Ok(_) => {}
            Err(err) => {
                let mut outcome = self.simple_failure(
                    attempt_id,
                    req,
                    pre.version.clone(),
                    format!("failed to compare live and target versions: {err}"),
                );
                self.persist_record(&mut outcome);
                return outcome;
            }
        }

        // 5b. Re-snapshot daemon after download to catch manual/supervisor restarts.
        let current = match self.daemon.snapshot() {
            Ok(snap) => snap,
            Err(err) => {
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: None,
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: Vec::new(),
                    message: format!("failed to re-snapshot daemon before backup: {err}"),
                };
                self.persist_record(&mut outcome);
                return outcome;
            }
        };
        if current.pid != pre.pid
            || current.binary_sha256 != pre.binary_sha256
            || current.version != pre.version
        {
            let mut outcome = UpgradeOutcome {
                exit_code: EXIT_DEFERRED_OR_HELD,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "held".to_owned(),
                from_version: pre.version.clone(),
                target_version: Some(verified.version.clone()),
                asset_name: Some(verified.asset_name.clone()),
                asset_sha256: Some(verified.asset_sha256.clone()),
                pre_pid: Some(pre.pid),
                post_pid: Some(current.pid),
                preserved_agents: pre.running_agents.clone(),
                systemd_unit,
                cancelled_jobs: Vec::new(),
                message: format!(
                    "daemon changed during upgrade preparation (pid {} -> {}, version {} -> {}); aborting before stop",
                    pre.pid, current.pid, pre.version, current.version
                ),
            };
            self.persist_record(&mut outcome);
            return outcome;
        }

        // 6. Backup current binary with fsync + SHA-256 readback.
        let backup_path = self.paths.backup_dir.join(format!("cccc-{attempt_id}.bak"));
        if let Err(err) = backup_binary(&pre.exe_path, &backup_path, &pre.binary_sha256) {
            let mut outcome = UpgradeOutcome {
                exit_code: EXIT_FAIL,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "failed".to_owned(),
                from_version: pre.version.clone(),
                target_version: Some(verified.version.clone()),
                asset_name: Some(verified.asset_name.clone()),
                asset_sha256: Some(verified.asset_sha256.clone()),
                pre_pid: Some(pre.pid),
                post_pid: None,
                preserved_agents: pre.running_agents.clone(),
                systemd_unit,
                cancelled_jobs: Vec::new(),
                message: format!("failed to back up prior binary: {err}"),
            };
            self.persist_record(&mut outcome);
            return outcome;
        }

        let expected_bin_sha = sha256_hex(&verified.binary_bytes);
        let restart_always = unit_info
            .as_ref()
            .is_some_and(|info| info.restart_policy == "always");

        // Under Restart=always, swap atomically BEFORE stopping the daemon so an
        // immediate systemd respawn execs the new binary instead of racing onto the old one.
        let mut swapped_before_stop = false;
        if restart_always {
            if let Err(err) =
                swap_binary_atomic(&pre.exe_path, &verified.binary_bytes, &expected_bin_sha)
            {
                let cancelled = self.cancel_systemd_jobs(systemd_unit.as_deref());
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: None,
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: cancelled,
                    message: format!("atomic binary swap before stop failed: {err}"),
                };
                self.persist_record(&mut outcome);
                return outcome;
            }
            swapped_before_stop = true;
        }

        // 7. Stop ONLY the daemon via keep-agents (ShutdownMode::PreserveAgents).
        let stop_report = match self.daemon.stop_preserving_agents(pre.pid) {
            Ok(report) => report,
            Err(err) => {
                let cancelled = self.cancel_systemd_jobs(systemd_unit.as_deref());
                let mut recovery_errors = Vec::new();
                if swapped_before_stop
                    && let Err(restore_err) =
                        restore_binary_atomic(&backup_path, &pre.exe_path, &pre.binary_sha256)
                {
                    recovery_errors.push(format!("restore failed: {restore_err}"));
                }
                // Confirmation may have been lost AFTER the daemon exited.
                // Probe liveness and restart the prior binary if the daemon is no longer reachable.
                if self.daemon.snapshot().is_err()
                    && let Err(restart_err) =
                        self.restart_daemon_only(&pre.exe_path, systemd_unit.as_deref())
                {
                    recovery_errors.push(format!("restart failed: {restart_err}"));
                }
                let message = self.record_recovery_errors(
                    attempt_id,
                    &verified.version,
                    &format!("keep-agents daemon stop failed: {err}"),
                    &recovery_errors,
                );
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: None,
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: cancelled,
                    message,
                };
                self.persist_record(&mut outcome);
                return outcome;
            }
        };

        if let Err(err) = validate_keep_agents_report(&stop_report, &pre.running_identities) {
            let cancelled = self.cancel_systemd_jobs(systemd_unit.as_deref());
            let mut recovery_errors = Vec::new();
            let restored_ok = if swapped_before_stop {
                match restore_binary_atomic(&backup_path, &pre.exe_path, &pre.binary_sha256) {
                    Ok(()) => true,
                    Err(restore_err) => {
                        recovery_errors.push(format!("restore failed: {restore_err}"));
                        false
                    }
                }
            } else {
                true
            };
            if restored_ok
                || sha256_file(&pre.exe_path).ok().as_deref() == Some(pre.binary_sha256.as_str())
            {
                if let Err(restart_err) =
                    self.restart_daemon_only(&pre.exe_path, systemd_unit.as_deref())
                {
                    recovery_errors.push(format!("restart failed: {restart_err}"));
                }
            } else {
                recovery_errors
                    .push("restart skipped: prior binary not verified on disk".to_owned());
            }
            let message = self.record_recovery_errors(
                attempt_id,
                &verified.version,
                &format!("keep-agents shutdown validation failed: {err}"),
                &recovery_errors,
            );
            let mut outcome = UpgradeOutcome {
                exit_code: EXIT_FAIL,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "failed".to_owned(),
                from_version: pre.version.clone(),
                target_version: Some(verified.version.clone()),
                asset_name: Some(verified.asset_name.clone()),
                asset_sha256: Some(verified.asset_sha256.clone()),
                pre_pid: Some(pre.pid),
                post_pid: None,
                preserved_agents: pre.running_agents.clone(),
                systemd_unit,
                cancelled_jobs: cancelled,
                message,
            };
            self.persist_record(&mut outcome);
            return outcome;
        }

        // 8. Atomic in-place binary swap with fsync + SHA-256 readback.
        if !swapped_before_stop
            && let Err(err) =
                swap_binary_atomic(&pre.exe_path, &verified.binary_bytes, &expected_bin_sha)
        {
            let cancelled = self.cancel_systemd_jobs(systemd_unit.as_deref());
            let mut recovery_errors = Vec::new();
            let restored_ok =
                match restore_binary_atomic(&backup_path, &pre.exe_path, &pre.binary_sha256) {
                    Ok(()) => true,
                    Err(restore_err) => {
                        recovery_errors.push(format!("restore failed: {restore_err}"));
                        false
                    }
                };
            if restored_ok
                || sha256_file(&pre.exe_path).ok().as_deref() == Some(pre.binary_sha256.as_str())
            {
                if let Err(restart_err) =
                    self.restart_daemon_only(&pre.exe_path, systemd_unit.as_deref())
                {
                    recovery_errors.push(format!("restart failed: {restart_err}"));
                }
            } else {
                recovery_errors
                    .push("restart skipped: prior binary not verified on disk".to_owned());
            }
            let message = self.record_recovery_errors(
                attempt_id,
                &verified.version,
                &format!("atomic binary swap failed: {err}"),
                &recovery_errors,
            );
            let mut outcome = UpgradeOutcome {
                exit_code: EXIT_FAIL,
                attempt_id: attempt_id.to_owned(),
                mode: req.mode.as_str().to_owned(),
                status: "failed".to_owned(),
                from_version: pre.version.clone(),
                target_version: Some(verified.version.clone()),
                asset_name: Some(verified.asset_name.clone()),
                asset_sha256: Some(verified.asset_sha256.clone()),
                pre_pid: Some(pre.pid),
                post_pid: None,
                preserved_agents: pre.running_agents.clone(),
                systemd_unit,
                cancelled_jobs: cancelled,
                message,
            };
            self.persist_record(&mut outcome);
            return outcome;
        }

        // 9. Restart daemon ONLY (never calling systemctl stop).
        if let Err(err) = self.restart_daemon_only(&pre.exe_path, systemd_unit.as_deref()) {
            return self.rollback_after_failure(
                attempt_id,
                req,
                &pre,
                &verified,
                &backup_path,
                systemd_unit,
                unit_info.as_ref(),
                format!("daemon restart after swap failed: {err}"),
            );
        }

        // 10. Post-swap health check.
        let health = self.verify_post_swap_health(
            &pre,
            &verified.version,
            &expected_bin_sha,
            systemd_unit.as_deref(),
        );
        match health {
            Ok(post) => {
                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_OK,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "applied".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: Some(post.pid),
                    preserved_agents: post.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: Vec::new(),
                    message: format!(
                        "upgraded cccc {} -> {} (pid {} -> {}, preserved {} agents)",
                        pre.version,
                        verified.version,
                        pre.pid,
                        post.pid,
                        pre.running_agents.len()
                    ),
                };
                self.persist_record(&mut outcome);
                let _ = self.daemon.broadcast_notice(
                    "info",
                    &format!("CCCC upgraded to {}", verified.version),
                    &outcome.message,
                );
                outcome
            }
            Err(health_err) => self.rollback_after_failure(
                attempt_id,
                req,
                &pre,
                &verified,
                &backup_path,
                systemd_unit,
                unit_info.as_ref(),
                health_err.to_string(),
            ),
        }
    }

    fn restart_daemon_only(&self, exe_path: &Path, systemd_unit: Option<&str>) -> Result<()> {
        if let Some(unit) = systemd_unit {
            // Under systemd (especially Restart=always + KillMode=control-group),
            // never call `systemctl stop`. Always inspect live state; if reinspection
            // fails, do NOT reuse a stale pre-stop "active" snapshot — assume the unit
            // may be down and call `systemctl start`.
            let needs_start = match self.systemd.inspect_unit(unit) {
                Ok(info) => matches!(
                    info.active_state.as_str(),
                    "inactive" | "failed" | "deactivating" | ""
                ),
                Err(_) => true,
            };
            if needs_start {
                self.systemd.start_unit(unit)?;
            }
            return Ok(());
        }
        self.daemon.start_daemon(exe_path)
    }

    fn verify_post_swap_health(
        &self,
        pre: &DaemonSnapshot,
        target_version: &str,
        expected_bin_sha: &str,
        systemd_unit: Option<&str>,
    ) -> Result<DaemonSnapshot> {
        let post = self.daemon.wait_for_ready(pre.pid, self.ready_timeout)?;
        if post.pid == pre.pid {
            bail!(
                "post-swap health check failed: daemon PID did not change (still {})",
                post.pid
            );
        }
        if post.version != target_version {
            bail!(
                "post-swap health check failed: expected version {target_version}, got {}",
                post.version
            );
        }
        if post.binary_sha256 != expected_bin_sha {
            bail!(
                "post-swap health check failed: live daemon binary sha256 mismatch: expected {expected_bin_sha}, got {}",
                post.binary_sha256
            );
        }
        let disk_sha = sha256_file(&pre.exe_path)?;
        if disk_sha != expected_bin_sha {
            bail!(
                "post-swap health check failed: on-disk binary sha256 mismatch: expected {expected_bin_sha}, got {disk_sha}"
            );
        }
        let missing = missing_identities(&pre.running_identities, &post.running_identities);
        if !missing.is_empty() {
            let names: Vec<String> = missing.into_iter().map(agent_label).collect();
            bail!(
                "post-swap health check failed: preserved agents missing or identity changed after restart: {}",
                names.join(", ")
            );
        }
        if let Some(unit) = systemd_unit {
            let post_unit = self.systemd.inspect_unit(unit)?;
            if post_unit.n_restarts != 0 {
                bail!(
                    "post-swap health check failed: systemd unit {unit} reported NRestarts={}",
                    post_unit.n_restarts
                );
            }
            if post_unit.active_state != "active" {
                bail!(
                    "post-swap health check failed: systemd unit {unit} ActiveState={}",
                    post_unit.active_state
                );
            }
            if post_unit.main_pid != post.pid {
                bail!(
                    "post-swap health check failed: systemd unit {unit} MainPID={} does not match live daemon pid {}",
                    post_unit.main_pid,
                    post.pid
                );
            }
        }
        Ok(post)
    }

    #[allow(clippy::too_many_arguments)]
    fn rollback_after_failure(
        &self,
        attempt_id: &str,
        req: &UpgradeRequest,
        pre: &DaemonSnapshot,
        verified: &crate::upgrade::release::VerifiedRelease,
        backup_path: &Path,
        systemd_unit: Option<String>,
        _unit_info: Option<&SystemdUnitInfo>,
        failure_reason: String,
    ) -> UpgradeOutcome {
        let cancelled = self.cancel_systemd_jobs(systemd_unit.as_deref());

        let mut stop_err: Option<anyhow::Error> = None;
        let mut failed_pid = pre.pid;
        if let Ok(current) = self.daemon.snapshot() {
            failed_pid = current.pid;
            if let Err(err) = self.daemon.stop_preserving_agents(current.pid) {
                stop_err = Some(err);
            }
        }

        let restore_result = match stop_err {
            Some(err) => Err(anyhow::anyhow!(
                "failed to stop unhealthy daemon (pid {failed_pid}) before rollback restore: {err}"
            )),
            None => restore_binary_atomic(backup_path, &pre.exe_path, &pre.binary_sha256)
                .and_then(|()| self.restart_daemon_only(&pre.exe_path, systemd_unit.as_deref()))
                .and_then(|()| {
                    let restored = self.daemon.wait_for_ready(failed_pid, self.ready_timeout)?;
                    if restored.pid == failed_pid {
                        bail!("restored daemon PID did not change from failed pid {failed_pid}");
                    }
                    let disk_sha = sha256_file(&pre.exe_path)?;
                    if disk_sha != pre.binary_sha256 {
                        bail!(
                            "restored binary digest mismatch: expected {}, got {disk_sha}",
                            pre.binary_sha256
                        );
                    }
                    if restored.binary_sha256 != pre.binary_sha256 {
                        bail!(
                            "restored live daemon binary sha256 mismatch: expected {}, got {}",
                            pre.binary_sha256,
                            restored.binary_sha256
                        );
                    }
                    if restored.version != pre.version {
                        bail!(
                            "restored daemon version mismatch: expected {}, got {}",
                            pre.version,
                            restored.version
                        );
                    }
                    if let Some(unit) = systemd_unit.as_deref() {
                        let post_unit = self.systemd.inspect_unit(unit)?;
                        if post_unit.active_state != "active" {
                            bail!(
                                "restored systemd unit {unit} ActiveState={}",
                                post_unit.active_state
                            );
                        }
                        if post_unit.main_pid != restored.pid {
                            bail!(
                                "restored systemd unit {unit} MainPID={} does not match live daemon pid {}",
                                post_unit.main_pid,
                                restored.pid
                            );
                        }
                    }
                    Ok(restored)
                }),
        };

        let now = Utc::now().to_rfc3339();
        match restore_result {
            Ok(restored) => {
                let latch = RollbackLatch {
                    reason: failure_reason.clone(),
                    created_at: now,
                    attempt_id: attempt_id.to_owned(),
                    from_version: pre.version.clone(),
                    failed_version: verified.version.clone(),
                    restored_sha256: Some(pre.binary_sha256.clone()),
                };
                let (exit_code, message) = match write_rollback_latch(&self.paths, &latch) {
                    Ok(()) => (
                        EXIT_ROLLED_BACK,
                        format!(
                            "rolled back to {} after upgrade to {} failed: {failure_reason}",
                            pre.version, verified.version
                        ),
                    ),
                    Err(err) => (
                        EXIT_FAIL,
                        format!(
                            "rolled back to {} after upgrade to {} failed: {failure_reason}; failed to persist rollback latch: {err}",
                            pre.version, verified.version
                        ),
                    ),
                };

                let mut outcome = UpgradeOutcome {
                    exit_code,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "rolled_back".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: Some(restored.pid),
                    preserved_agents: restored.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: cancelled,
                    message,
                };
                self.persist_record(&mut outcome);
                let _ = self.daemon.broadcast_notice(
                    "error",
                    &format!("CCCC upgrade rolled back to {}", pre.version),
                    &outcome.message,
                );
                outcome
            }
            Err(restore_err) => {
                let hold = HoldState {
                    reason: format!(
                        "upgrade failed ({failure_reason}) and rollback restore failed ({restore_err})"
                    ),
                    created_at: now,
                    attempt_id: Some(attempt_id.to_owned()),
                    failed_version: Some(verified.version.clone()),
                    details: Some(restore_err.to_string()),
                };
                let message = match write_recovery_hold(&self.paths, &hold) {
                    Ok(()) => hold.reason.clone(),
                    Err(err) => format!("{}; failed to persist recovery hold: {err}", hold.reason),
                };

                let mut outcome = UpgradeOutcome {
                    exit_code: EXIT_FAIL,
                    attempt_id: attempt_id.to_owned(),
                    mode: req.mode.as_str().to_owned(),
                    status: "failed".to_owned(),
                    from_version: pre.version.clone(),
                    target_version: Some(verified.version.clone()),
                    asset_name: Some(verified.asset_name.clone()),
                    asset_sha256: Some(verified.asset_sha256.clone()),
                    pre_pid: Some(pre.pid),
                    post_pid: None,
                    preserved_agents: pre.running_agents.clone(),
                    systemd_unit,
                    cancelled_jobs: cancelled,
                    message,
                };
                self.persist_record(&mut outcome);
                outcome
            }
        }
    }

    fn record_recovery_errors(
        &self,
        attempt_id: &str,
        target_version: &str,
        primary_error: &str,
        recovery_errors: &[String],
    ) -> String {
        if recovery_errors.is_empty() {
            return primary_error.to_owned();
        }
        let combined = format!("{primary_error}; {}", recovery_errors.join("; "));
        let hold = HoldState {
            reason: combined.clone(),
            created_at: Utc::now().to_rfc3339(),
            attempt_id: Some(attempt_id.to_owned()),
            failed_version: Some(target_version.to_owned()),
            details: Some(recovery_errors.join("; ")),
        };
        if let Err(hold_err) = write_recovery_hold(&self.paths, &hold) {
            return format!("{combined}; failed to write recovery hold: {hold_err}");
        }
        combined
    }

    fn cancel_systemd_jobs(&self, systemd_unit: Option<&str>) -> Vec<String> {
        match systemd_unit {
            Some(unit) => {
                let owned = BTreeSet::new();
                cancel_queued_stop_or_restart_jobs(self.systemd, unit, &owned)
            }
            None => Vec::new(),
        }
    }

    fn simple_failure(
        &self,
        attempt_id: &str,
        req: &UpgradeRequest,
        from_version: String,
        message: String,
    ) -> UpgradeOutcome {
        UpgradeOutcome {
            exit_code: EXIT_FAIL,
            attempt_id: attempt_id.to_owned(),
            mode: req.mode.as_str().to_owned(),
            status: "failed".to_owned(),
            from_version,
            target_version: None,
            asset_name: None,
            asset_sha256: None,
            pre_pid: None,
            post_pid: None,
            preserved_agents: Vec::new(),
            systemd_unit: None,
            cancelled_jobs: Vec::new(),
            message,
        }
    }

    fn persist_record(&self, outcome: &mut UpgradeOutcome) {
        let record = UpgradeRecord {
            attempt_id: outcome.attempt_id.clone(),
            timestamp: Utc::now().to_rfc3339(),
            mode: outcome.mode.clone(),
            status: outcome.status.clone(),
            from_version: outcome.from_version.clone(),
            target_version: outcome.target_version.clone(),
            asset_name: outcome.asset_name.clone(),
            asset_sha256: outcome.asset_sha256.clone(),
            pre_pid: outcome.pre_pid,
            post_pid: outcome.post_pid,
            preserved_agents: outcome.preserved_agents.clone(),
            reason: if outcome.status == "applied" || outcome.status == "up_to_date" {
                None
            } else {
                Some(outcome.message.clone())
            },
            systemd_unit: outcome.systemd_unit.clone(),
            cancelled_jobs: outcome.cancelled_jobs.clone(),
        };
        if let Err(err) = write_last_record(&self.paths, &record) {
            outcome.message = format!("{}; failed to persist last.json: {err}", outcome.message);
            outcome.exit_code = EXIT_FAIL;
        }
    }
}

fn missing_identities<'a>(
    expected: &'a [AgentIdentity],
    actual: &[AgentIdentity],
) -> Vec<&'a AgentIdentity> {
    expected
        .iter()
        .filter(|want| {
            !actual.iter().any(|got| {
                got.group_id == want.group_id
                    && got.actor_id == want.actor_id
                    && got.actor_created_at == want.actor_created_at
                    && got.generation == want.generation
                    && got.owner_id == want.owner_id
            })
        })
        .collect()
}

fn validate_keep_agents_report(
    report: &ShutdownReport,
    expected_identities: &[AgentIdentity],
) -> Result<()> {
    if report.mode != ShutdownMode::PreserveAgents {
        bail!(
            "expected ShutdownMode::PreserveAgents, got {:?}",
            report.mode
        );
    }
    if report.unconfirmed_count() > 0 {
        bail!(
            "shutdown receipt reported {} unconfirmed agents/terminals",
            report.unconfirmed_count()
        );
    }
    let missing = missing_identities(expected_identities, &report.retained);
    if !missing.is_empty() {
        let names: Vec<String> = missing.into_iter().map(agent_label).collect();
        bail!(
            "expected all {} running agents to be retained in keep-agents receipt; missing or identity-mismatched: {}",
            expected_identities.len(),
            names.join(", ")
        );
    }
    Ok(())
}

fn backup_binary(source: &Path, backup_path: &Path, expected_sha256: &str) -> Result<()> {
    let bytes = fs::read(source)
        .with_context(|| format!("failed to read current binary {}", source.display()))?;
    write_atomic_fsync(backup_path, &bytes)
        .with_context(|| format!("failed to write backup {}", backup_path.display()))?;
    let actual_sha = sha256_file(backup_path)
        .with_context(|| format!("failed to verify backup {}", backup_path.display()))?;
    if actual_sha != expected_sha256 {
        bail!("backup SHA-256 mismatch: expected {expected_sha256}, got {actual_sha}");
    }
    Ok(())
}

fn swap_binary_atomic(target_path: &Path, new_bytes: &[u8], expected_sha256: &str) -> Result<()> {
    write_atomic_fsync_preserving_mode(target_path, new_bytes)
        .with_context(|| format!("failed to atomically swap {}", target_path.display()))?;
    let actual_sha = sha256_file(target_path).with_context(|| {
        format!(
            "failed to read back swapped binary {}",
            target_path.display()
        )
    })?;
    if actual_sha != expected_sha256 {
        bail!("swapped binary SHA-256 mismatch: expected {expected_sha256}, got {actual_sha}");
    }
    Ok(())
}

fn restore_binary_atomic(
    backup_path: &Path,
    target_path: &Path,
    expected_sha256: &str,
) -> Result<()> {
    let bytes = fs::read(backup_path)
        .with_context(|| format!("failed to read backup {}", backup_path.display()))?;
    let backup_sha = sha256_hex(&bytes);
    if backup_sha != expected_sha256 {
        bail!("backup file corrupted: expected {expected_sha256}, got {backup_sha}");
    }
    write_atomic_fsync_preserving_mode(target_path, &bytes)
        .with_context(|| format!("failed to restore binary {}", target_path.display()))?;
    let restored_sha = sha256_file(target_path)?;
    if restored_sha != expected_sha256 {
        bail!("restored binary SHA-256 mismatch: expected {expected_sha256}, got {restored_sha}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    use cccc_core::upgrade::{
        read_last_record, read_recovery_hold, read_rollback_latch, write_hold_file,
    };
    use flate2::Compression;
    use flate2::write::GzEncoder;

    use crate::upgrade::release::HttpReleaseFetcher;
    use crate::upgrade::systemd::SystemdJob;

    fn make_tar_gz_binary(binary_bytes: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        {
            let mut builder = tar::Builder::new(&mut encoder);
            let mut header = tar::Header::new_gnu();
            header.set_size(binary_bytes.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            builder
                .append_data(&mut header, "cccc-v0.4.79/cccc", binary_bytes)
                .expect("append cccc");
            builder.finish().expect("finish tar");
        }
        encoder.finish().expect("finish gz")
    }

    /// Starts a local zero-network HTTP server serving configured paths.
    fn spawn_fake_github_server(routes: HashMap<String, Vec<u8>>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind local listener");
        let addr = listener.local_addr().expect("local addr");
        let routes = Arc::new(routes);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let routes = Arc::clone(&routes);
                std::thread::spawn(move || {
                    let mut stream = stream;
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");
                    if let Some(body) = routes.get(path) {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes());
                        let _ = stream.write_all(body);
                    } else {
                        let body = b"not found";
                        let header = format!(
                            "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes());
                        let _ = stream.write_all(body);
                    }
                });
            }
        });
        format!("http://{addr}")
    }

    fn build_fake_server(
        asset_name: &str,
        archive_bytes: Vec<u8>,
        sums_text: String,
        tag: &str,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind listener");
        let addr = listener.local_addr().expect("local addr");
        let base = format!("http://{addr}");
        let releases_json = serde_json::to_vec(&json!([
            {
                "tag_name": "v0.4.78",
                "draft": false,
                "prerelease": false,
                "assets": []
            },
            {
                "tag_name": tag,
                "draft": false,
                "prerelease": false,
                "html_url": format!("{base}/releases/{tag}"),
                "assets": [
                    {
                        "name": "SHA256SUMS",
                        "browser_download_url": format!("{base}/download/{tag}/SHA256SUMS")
                    },
                    {
                        "name": asset_name,
                        "browser_download_url": format!("{base}/download/{tag}/{asset_name}")
                    }
                ]
            }
        ]))
        .expect("releases json");

        let mut routes: HashMap<String, Vec<u8>> = HashMap::new();
        routes.insert("/repos/ChesterRa/cccc/releases".to_owned(), releases_json);
        routes.insert(
            format!("/download/{tag}/SHA256SUMS"),
            sums_text.into_bytes(),
        );
        routes.insert(format!("/download/{tag}/{asset_name}"), archive_bytes);
        let routes = Arc::new(routes);

        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let routes = Arc::clone(&routes);
                std::thread::spawn(move || {
                    let mut stream = stream;
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");
                    if let Some(body) = routes.get(path) {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes());
                        let _ = stream.write_all(body);
                    } else {
                        let header = "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found";
                        let _ = stream.write_all(header.as_bytes());
                    }
                });
            }
        });
        base
    }

    #[derive(Default)]
    struct MockDaemonState {
        pid: u32,
        exe_path: PathBuf,
        version: String,
        running_agents: Vec<String>,
        running_identities: Vec<AgentIdentity>,
        post_swap_pid: Option<u32>,
        post_swap_version: Option<String>,
        post_swap_agents: Option<Vec<String>>,
        post_swap_identities: Option<Vec<AgentIdentity>>,
        stop_calls: Vec<u32>,
        start_calls: Vec<PathBuf>,
        notices: Vec<(String, String, String)>,
        fail_stop: bool,
        fail_stop_after_exit: bool,
        invalid_report_mode: bool,
        fail_start: bool,
        daemon_down: bool,
        fail_rollback_stop: bool,
        post_swap_sha256: Option<String>,
        keep_pid_on_rollback: bool,
        fail_restore_version: bool,
        swapped_once: bool,
        bytes_on_disk_at_stop: Vec<Vec<u8>>,
        create_dir_on_stop: Option<PathBuf>,
    }

    struct MockDaemon {
        state: Mutex<MockDaemonState>,
    }

    impl MockDaemon {
        fn new(exe_path: PathBuf, pid: u32, version: &str, agents: Vec<&str>) -> Self {
            let running_agents: Vec<String> = agents.into_iter().map(str::to_owned).collect();
            let running_identities: Vec<AgentIdentity> = running_agents
                .iter()
                .map(|agent| AgentIdentity {
                    group_id: "g1".to_owned(),
                    actor_id: agent.clone(),
                    actor_created_at: "2026-12-18T00:00:00Z".to_owned(),
                    generation: None,
                    owner_id: None,
                })
                .collect();
            Self {
                state: Mutex::new(MockDaemonState {
                    pid,
                    exe_path,
                    version: version.to_owned(),
                    running_agents,
                    running_identities,
                    ..Default::default()
                }),
            }
        }
    }

    impl DaemonOps for MockDaemon {
        fn snapshot(&self) -> Result<DaemonSnapshot> {
            let st = self.state.lock().expect("lock");
            if st.daemon_down {
                bail!("daemon is not running");
            }
            let sha = if st.swapped_once {
                st.post_swap_sha256
                    .clone()
                    .unwrap_or(sha256_file(&st.exe_path)?)
            } else {
                sha256_file(&st.exe_path)?
            };
            Ok(DaemonSnapshot {
                pid: st.pid,
                exe_path: st.exe_path.clone(),
                binary_sha256: sha,
                version: st.version.clone(),
                running_agents: st.running_agents.clone(),
                running_identities: st.running_identities.clone(),
            })
        }

        fn stop_preserving_agents(&self, expected_pid: u32) -> Result<ShutdownReport> {
            let mut st = self.state.lock().expect("lock");
            st.stop_calls.push(expected_pid);
            if let Ok(bytes) = fs::read(&st.exe_path) {
                st.bytes_on_disk_at_stop.push(bytes);
            }
            if let Some(dir) = st.create_dir_on_stop.take() {
                let _ = fs::create_dir_all(dir);
            }
            if st.fail_stop_after_exit {
                st.daemon_down = true;
                bail!("simulated lost stop confirmation after exit");
            }
            if st.fail_stop || (st.fail_rollback_stop && st.swapped_once) {
                bail!("simulated keep-agents stop failure");
            }
            if st.invalid_report_mode {
                return Ok(ShutdownReport::new(
                    expected_pid,
                    "req-invalid-mode".to_owned(),
                    ShutdownMode::Stop,
                ));
            }
            let mut report = ShutdownReport::new(
                expected_pid,
                "req-test".to_owned(),
                ShutdownMode::PreserveAgents,
            );
            report.retained.extend(st.running_identities.clone());
            Ok(report)
        }

        fn start_daemon(&self, exe_path: &Path) -> Result<()> {
            let mut st = self.state.lock().expect("lock");
            st.start_calls.push(exe_path.to_path_buf());
            if st.fail_start {
                bail!("simulated daemon start failure");
            }
            st.daemon_down = false;
            let disk = fs::read_to_string(exe_path).unwrap_or_default();
            if !st.swapped_once {
                st.swapped_once = true;
                if let Some(pid) = st.post_swap_pid {
                    st.pid = pid;
                } else {
                    st.pid += 100;
                }
                if let Some(ver) = st.post_swap_version.clone() {
                    st.version = ver;
                } else if disk.contains("0.4.79") {
                    st.version = "0.4.79".to_owned();
                }
                if let Some(identities) = st.post_swap_identities.clone() {
                    st.running_agents = identities.iter().map(agent_label).collect();
                    st.running_identities = identities;
                } else if let Some(agents) = st.post_swap_agents.clone() {
                    st.running_identities = agents
                        .iter()
                        .map(|agent| AgentIdentity {
                            group_id: "g1".to_owned(),
                            actor_id: agent.clone(),
                            actor_created_at: "2026-12-18T00:00:00Z".to_owned(),
                            generation: None,
                            owner_id: None,
                        })
                        .collect();
                    st.running_agents = agents;
                }
            } else {
                // Rollback restart
                st.post_swap_sha256 = None;
                if !st.keep_pid_on_rollback {
                    st.pid += 100;
                }
                if st.fail_restore_version {
                    st.version = "0.0.0-broken".to_owned();
                } else if disk.contains("0.4.78") {
                    st.version = "0.4.78".to_owned();
                }
            }
            Ok(())
        }

        fn wait_for_ready(&self, _previous_pid: u32, _timeout: Duration) -> Result<DaemonSnapshot> {
            self.snapshot()
        }

        fn broadcast_notice(&self, kind: &str, title: &str, message: &str) -> Result<()> {
            let mut st = self.state.lock().expect("lock");
            st.notices
                .push((kind.to_owned(), title.to_owned(), message.to_owned()));
            Ok(())
        }
    }

    #[derive(Default)]
    struct MockSystemdState {
        unit: Option<String>,
        unit_info: Option<SystemdUnitInfo>,
        caller_in_unit: bool,
        jobs: Vec<SystemdJob>,
        started_units: Vec<String>,
        cancelled_jobs: Vec<String>,
        commands_called: Vec<String>,
        inspect_calls: usize,
        fail_inspect_once: Option<usize>,
    }

    struct MockSystemd {
        state: Mutex<MockSystemdState>,
        on_start_daemon: Option<Arc<MockDaemon>>,
    }

    impl MockSystemd {
        fn none() -> Self {
            Self {
                state: Mutex::new(MockSystemdState::default()),
                on_start_daemon: None,
            }
        }
    }

    impl SystemdControl for MockSystemd {
        fn detect_unit(&self, _daemon_pid: u32) -> Option<String> {
            self.state.lock().expect("lock").unit.clone()
        }

        fn inspect_unit(&self, unit: &str) -> Result<SystemdUnitInfo> {
            let mut st = self.state.lock().expect("lock");
            st.commands_called.push(format!("show {unit}"));
            st.inspect_calls += 1;
            if st.fail_inspect_once == Some(st.inspect_calls) {
                bail!("simulated systemd inspect failure");
            }
            st.unit_info
                .clone()
                .ok_or_else(|| anyhow::anyhow!("unit {unit} not found"))
        }

        fn caller_in_unit(&self, _unit: &str) -> bool {
            self.state.lock().expect("lock").caller_in_unit
        }

        fn list_jobs(&self) -> Result<Vec<SystemdJob>> {
            let mut st = self.state.lock().expect("lock");
            st.commands_called.push("list-jobs".to_owned());
            Ok(st.jobs.clone())
        }

        fn cancel_job(&self, job_id: &str) -> Result<()> {
            let mut st = self.state.lock().expect("lock");
            st.commands_called.push(format!("cancel {job_id}"));
            st.cancelled_jobs.push(job_id.to_owned());
            Ok(())
        }

        fn start_unit(&self, unit: &str) -> Result<()> {
            {
                let mut st = self.state.lock().expect("lock");
                st.commands_called.push(format!("start {unit}"));
                st.started_units.push(unit.to_owned());
                if let Some(info) = st.unit_info.as_mut() {
                    info.active_state = "active".to_owned();
                }
            }
            if let Some(daemon) = &self.on_start_daemon {
                let exe = daemon.state.lock().expect("lock").exe_path.clone();
                daemon.start_daemon(&exe)?;
                let new_pid = daemon.state.lock().expect("lock").pid;
                if let Some(info) = self.state.lock().expect("lock").unit_info.as_mut() {
                    info.main_pid = new_pid;
                }
            }
            Ok(())
        }
    }

    fn base_request(mode: UpgradeMode, requested_tag: Option<&str>) -> UpgradeRequest {
        UpgradeRequest {
            mode,
            repo: "ChesterRa/cccc".to_owned(),
            channel: "stable".to_owned(),
            requested_tag: requested_tag.map(str::to_owned),
            os: "linux".to_owned(),
            arch: "x86_64".to_owned(),
            force_same_version: false,
        }
    }

    #[test]
    fn fake_github_server_check_version_valid_mismatch_and_missing_sum() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("bin/cccc");
        fs::create_dir_all(exe_path.parent().expect("parent")).expect("mkdir");
        let old_bytes = b"cccc-binary-0.4.78";
        fs::write(&exe_path, old_bytes).expect("write old binary");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let good_sha = sha256_hex(&archive);
        let good_sums = format!("{good_sha}  {asset_name}\n");

        // 1. Valid server: --check and --version <tag>
        let base_url = build_fake_server(asset_name, archive.clone(), good_sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");
        let daemon = MockDaemon::new(exe_path.clone(), 1001, "0.4.78", vec!["agent-a"]);
        let systemd = MockSystemd::none();
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &systemd)
            .with_ready_timeout(Duration::from_secs(2));

        let check = engine.run(&base_request(UpgradeMode::Check, None));
        assert_eq!(check.exit_code, EXIT_OK);
        assert_eq!(check.status, "available");
        assert_eq!(check.target_version.as_deref(), Some("0.4.79"));

        let check_tag = engine.run(&base_request(UpgradeMode::Check, Some("0.4.79")));
        assert_eq!(check_tag.exit_code, EXIT_OK);
        assert_eq!(check_tag.target_version.as_deref(), Some("0.4.79"));

        // 2. Checksum mismatch: fails closed, binary untouched
        let bad_sums = format!("{}  {asset_name}\n", "0".repeat(64));
        let bad_url = build_fake_server(asset_name, archive.clone(), bad_sums, "v0.4.79");
        let bad_fetcher = HttpReleaseFetcher::with_api_base(bad_url).expect("bad fetcher");
        let bad_engine = UpgradeEngine::new(paths.clone(), &bad_fetcher, &daemon, &systemd)
            .with_ready_timeout(Duration::from_secs(2));
        let mismatch = bad_engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(mismatch.exit_code, EXIT_FAIL);
        assert!(mismatch.message.contains("SHA-256 mismatch"));
        assert_eq!(fs::read(&exe_path).expect("read exe"), old_bytes);

        // 3. Missing sum: fails closed, binary untouched
        let missing_sums = format!("{}  other-asset.tar.gz\n", "f".repeat(64));
        let missing_url = build_fake_server(asset_name, archive, missing_sums, "v0.4.79");
        let missing_fetcher =
            HttpReleaseFetcher::with_api_base(missing_url).expect("missing fetcher");
        let missing_engine = UpgradeEngine::new(paths.clone(), &missing_fetcher, &daemon, &systemd)
            .with_ready_timeout(Duration::from_secs(2));
        let missing = missing_engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(missing.exit_code, EXIT_FAIL);
        assert!(missing.message.contains("missing SHA-256 checksum"));
        assert_eq!(fs::read(&exe_path).expect("read exe"), old_bytes);

        // 4. Operator hold file blocks apply with exit code 10
        write_hold_file(&paths, "operator pause").expect("write hold");
        let held = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(held.exit_code, EXIT_DEFERRED_OR_HELD);
        assert_eq!(held.status, "held");
        assert_eq!(fs::read(&exe_path).expect("read exe"), old_bytes);
    }

    #[test]
    fn keep_agents_survival_across_binary_swap_and_daemon_restart() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("bin/cccc");
        fs::create_dir_all(exe_path.parent().expect("parent")).expect("mkdir");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");

        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");
        let daemon = MockDaemon::new(exe_path.clone(), 2000, "0.4.78", vec!["agent-a", "agent-b"]);
        let systemd = MockSystemd::none();
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &systemd)
            .with_ready_timeout(Duration::from_secs(2));

        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_OK);
        assert_eq!(outcome.status, "applied");
        assert_eq!(outcome.pre_pid, Some(2000));
        assert_eq!(outcome.post_pid, Some(2100));
        assert_eq!(outcome.target_version.as_deref(), Some("0.4.79"));
        assert_eq!(outcome.preserved_agents, vec!["agent-a", "agent-b"]);
        assert_eq!(fs::read(&exe_path).expect("read swapped"), new_bytes);

        let st = daemon.state.lock().expect("lock");
        assert_eq!(st.stop_calls, vec![2000]);
        assert_eq!(st.start_calls, vec![exe_path]);
        assert_eq!(st.notices.len(), 1);
        assert_eq!(st.notices[0].0, "info");

        let record = read_last_record(&paths)
            .expect("read last")
            .expect("record present");
        assert_eq!(record.status, "applied");
        assert_eq!(record.preserved_agents, vec!["agent-a", "agent-b"]);
    }

    #[test]
    fn systemd_restart_always_control_group_never_stops_unit_and_cancels_queued_jobs_on_abort() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("bin/cccc");
        fs::create_dir_all(exe_path.parent().expect("parent")).expect("mkdir");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = Arc::new(MockDaemon::new(
            exe_path.clone(),
            3000,
            "0.4.78",
            vec!["agent-a"],
        ));
        let systemd = MockSystemd {
            state: Mutex::new(MockSystemdState {
                unit: Some("cccc.service".to_owned()),
                unit_info: Some(SystemdUnitInfo {
                    unit: "cccc.service".to_owned(),
                    active_state: "inactive".to_owned(),
                    main_pid: 3000,
                    n_restarts: 0,
                    restart_policy: "always".to_owned(),
                    kill_mode: "control-group".to_owned(),
                    control_group: "/system.slice/cccc.service".to_owned(),
                }),
                caller_in_unit: false,
                jobs: vec![],
                started_units: vec![],
                cancelled_jobs: vec![],
                commands_called: vec![],
                inspect_calls: 0,
                fail_inspect_once: None,
            }),
            on_start_daemon: Some(Arc::clone(&daemon)),
        };

        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths.clone(), &fetcher, daemon.as_ref(), &systemd)
            .with_ready_timeout(Duration::from_secs(2));

        let ok = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(ok.exit_code, EXIT_OK);
        assert_eq!(ok.status, "applied");
        assert_eq!(ok.systemd_unit.as_deref(), Some("cccc.service"));
        {
            let st = systemd.state.lock().expect("lock");
            assert!(
                st.commands_called
                    .iter()
                    .all(|cmd| !cmd.starts_with("stop")),
                "systemctl stop must never be called"
            );
            assert_eq!(st.started_units, vec!["cccc.service"]);
        }

        // Now test aborting mid-swap cancels queued `stop` and `restart` jobs
        let daemon_abort = MockDaemon::new(exe_path.clone(), 4000, "0.4.78", vec!["agent-a"]);
        daemon_abort.state.lock().expect("lock").fail_stop = true;
        let systemd_abort = MockSystemd {
            state: Mutex::new(MockSystemdState {
                unit: Some("cccc.service".to_owned()),
                unit_info: Some(SystemdUnitInfo {
                    unit: "cccc.service".to_owned(),
                    active_state: "active".to_owned(),
                    main_pid: 4000,
                    n_restarts: 0,
                    restart_policy: "always".to_owned(),
                    kill_mode: "control-group".to_owned(),
                    control_group: "/system.slice/cccc.service".to_owned(),
                }),
                caller_in_unit: false,
                jobs: vec![
                    SystemdJob {
                        id: "501".to_owned(),
                        unit: "cccc.service".to_owned(),
                        job_type: "stop".to_owned(),
                        state: "waiting".to_owned(),
                    },
                    SystemdJob {
                        id: "502".to_owned(),
                        unit: "cccc.service".to_owned(),
                        job_type: "restart".to_owned(),
                        state: "waiting".to_owned(),
                    },
                    SystemdJob {
                        id: "503".to_owned(),
                        unit: "other.service".to_owned(),
                        job_type: "stop".to_owned(),
                        state: "waiting".to_owned(),
                    },
                ],
                started_units: vec![],
                cancelled_jobs: vec![],
                commands_called: vec![],
                inspect_calls: 0,
                fail_inspect_once: None,
            }),
            on_start_daemon: None,
        };
        let abort_paths = UpgradePaths::from_root(temp.path().join("upgrade-abort"));
        let abort_engine = UpgradeEngine::new(abort_paths, &fetcher, &daemon_abort, &systemd_abort)
            .with_ready_timeout(Duration::from_secs(2));
        let aborted = abort_engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(aborted.exit_code, EXIT_FAIL);
        assert!(aborted.cancelled_jobs.is_empty());
        let st = systemd_abort.state.lock().expect("lock");
        assert!(st.cancelled_jobs.is_empty());
    }

    struct RollbackCase<'a> {
        name: &'a str,
        post_pid: Option<u32>,
        post_ver: Option<&'a str>,
        post_agents: Option<&'a [&'a str]>,
        expected_substr: &'a str,
    }

    #[test]
    fn rollback_triggers_on_stale_pid_wrong_version_and_missing_agent() {
        let cases = [
            RollbackCase {
                name: "stale_pid",
                post_pid: Some(5000),
                post_ver: Some("0.4.79"),
                post_agents: None,
                expected_substr: "PID did not change",
            },
            RollbackCase {
                name: "wrong_version",
                post_pid: Some(5100),
                post_ver: Some("0.4.78"),
                post_agents: None,
                expected_substr: "expected version 0.4.79",
            },
            RollbackCase {
                name: "missing_agent",
                post_pid: Some(5100),
                post_ver: Some("0.4.79"),
                post_agents: Some(&["agent-a"]),
                expected_substr: "preserved agents missing",
            },
        ];

        for RollbackCase {
            name,
            post_pid,
            post_ver,
            post_agents,
            expected_substr,
        } in cases
        {
            let temp = tempfile::tempdir().expect("tempdir");
            let exe_path = temp.path().join("bin/cccc");
            fs::create_dir_all(exe_path.parent().expect("parent")).expect("mkdir");
            let old_bytes = b"cccc-binary-0.4.78";
            fs::write(&exe_path, old_bytes).expect("write old");

            let new_bytes = b"cccc-binary-0.4.79";
            let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
            let archive = make_tar_gz_binary(new_bytes);
            let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
            let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
            let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

            let daemon =
                MockDaemon::new(exe_path.clone(), 5000, "0.4.78", vec!["agent-a", "agent-b"]);
            {
                let mut st = daemon.state.lock().expect("lock");
                st.post_swap_pid = post_pid;
                st.post_swap_version = post_ver.map(str::to_owned);
                st.post_swap_agents =
                    post_agents.map(|list| list.iter().map(|s| (*s).to_owned()).collect());
            }
            let systemd = MockSystemd::none();
            let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
            let engine = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &systemd)
                .with_ready_timeout(Duration::from_secs(2));

            let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
            assert_eq!(outcome.exit_code, EXIT_ROLLED_BACK, "case {name}");
            assert_eq!(outcome.status, "rolled_back", "case {name}");
            assert!(
                outcome.message.contains(expected_substr),
                "case {name}: {}",
                outcome.message
            );
            // Prior binary restored byte-for-byte on disk
            assert_eq!(
                fs::read(&exe_path).expect("read restored"),
                old_bytes,
                "case {name}"
            );

            // last.json and rollback-latch.json persisted
            let record = read_last_record(&paths)
                .expect("read last")
                .expect("record present");
            assert_eq!(record.status, "rolled_back", "case {name}");
            assert!(
                record
                    .reason
                    .as_deref()
                    .unwrap_or("")
                    .contains(expected_substr),
                "case {name}"
            );

            let latch = read_rollback_latch(&paths)
                .expect("read latch")
                .expect("latch present");
            assert_eq!(latch.failed_version, "0.4.79", "case {name}");
            assert!(latch.reason.contains(expected_substr), "case {name}");

            // Loud ledger notice emitted
            let st = daemon.state.lock().expect("lock");
            assert_eq!(st.notices.len(), 1, "case {name}");
            assert_eq!(st.notices[0].0, "error", "case {name}");
        }
    }

    #[test]
    fn recovery_hold_is_written_when_rollback_restore_verification_fails() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("bin/cccc");
        fs::create_dir_all(exe_path.parent().expect("parent")).expect("mkdir");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 6000, "0.4.78", vec!["agent-a"]);
        {
            let mut st = daemon.state.lock().expect("lock");
            st.post_swap_pid = Some(6000); // stale PID -> triggers rollback
            st.fail_restore_version = true; // restored daemon reports wrong version -> recovery hold
        }
        let systemd = MockSystemd::none();
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &systemd)
            .with_ready_timeout(Duration::from_secs(2));

        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_FAIL);
        assert_eq!(outcome.status, "failed");
        assert!(read_recovery_hold(&paths).expect("read hold").is_some());
        assert!(check_apply_blocked(&paths).is_some());
    }

    #[test]
    fn spawn_fake_github_server_handles_404_cleanly() {
        let base = spawn_fake_github_server(HashMap::new());
        let fetcher = HttpReleaseFetcher::with_api_base(base).expect("fetcher");
        assert!(fetcher.fetch_releases("ChesterRa/cccc").is_err());
    }

    #[test]
    fn apply_holds_when_caller_is_inside_systemd_unit_cgroup() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 3100, "0.4.78", vec!["agent-a"]);
        let systemd = MockSystemd {
            state: Mutex::new(MockSystemdState {
                unit: Some("cccc.service".to_owned()),
                unit_info: Some(SystemdUnitInfo {
                    unit: "cccc.service".to_owned(),
                    active_state: "active".to_owned(),
                    main_pid: 3100,
                    n_restarts: 0,
                    restart_policy: "always".to_owned(),
                    kill_mode: "control-group".to_owned(),
                    control_group: "/system.slice/cccc.service".to_owned(),
                }),
                caller_in_unit: true,
                ..Default::default()
            }),
            on_start_daemon: None,
        };

        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths, &fetcher, &daemon, &systemd);
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_DEFERRED_OR_HELD);
        assert_eq!(outcome.status, "held");
        assert!(outcome.message.contains("KillMode=control-group"));
        assert!(daemon.state.lock().expect("lock").stop_calls.is_empty());
        assert_eq!(fs::read(&exe_path).expect("read"), b"cccc-binary-0.4.78");
    }

    #[test]
    fn restart_always_swaps_binary_before_stopping_daemon() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = Arc::new(MockDaemon::new(
            exe_path.clone(),
            3200,
            "0.4.78",
            vec!["agent-a"],
        ));
        let systemd = MockSystemd {
            state: Mutex::new(MockSystemdState {
                unit: Some("cccc.service".to_owned()),
                unit_info: Some(SystemdUnitInfo {
                    unit: "cccc.service".to_owned(),
                    active_state: "inactive".to_owned(),
                    main_pid: 3200,
                    n_restarts: 0,
                    restart_policy: "always".to_owned(),
                    kill_mode: "control-group".to_owned(),
                    control_group: "/system.slice/cccc.service".to_owned(),
                }),
                caller_in_unit: false,
                ..Default::default()
            }),
            on_start_daemon: Some(Arc::clone(&daemon)),
        };

        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths, &fetcher, daemon.as_ref(), &systemd)
            .with_ready_timeout(Duration::from_secs(2));
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_OK);
        let st = daemon.state.lock().expect("lock");
        assert_eq!(
            st.bytes_on_disk_at_stop.first().map(Vec::as_slice),
            Some(new_bytes.as_slice())
        );
    }

    #[test]
    fn failed_post_stop_reinspection_starts_unit_instead_of_reusing_stale_active() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = Arc::new(MockDaemon::new(
            exe_path.clone(),
            3300,
            "0.4.78",
            vec!["agent-a"],
        ));
        let systemd = MockSystemd {
            state: Mutex::new(MockSystemdState {
                unit: Some("cccc.service".to_owned()),
                unit_info: Some(SystemdUnitInfo {
                    unit: "cccc.service".to_owned(),
                    active_state: "active".to_owned(),
                    main_pid: 3300,
                    n_restarts: 0,
                    restart_policy: "on-failure".to_owned(),
                    kill_mode: "control-group".to_owned(),
                    control_group: "/system.slice/cccc.service".to_owned(),
                }),
                caller_in_unit: false,
                fail_inspect_once: Some(2),
                ..Default::default()
            }),
            on_start_daemon: Some(Arc::clone(&daemon)),
        };

        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let engine = UpgradeEngine::new(paths, &fetcher, daemon.as_ref(), &systemd)
            .with_ready_timeout(Duration::from_secs(2));
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_OK);
        assert_eq!(
            systemd.state.lock().expect("lock").started_units,
            vec!["cccc.service"]
        );
    }

    #[test]
    fn unconfirmed_stop_after_exit_restarts_daemon_and_writes_hold_on_restart_error() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 4100, "0.4.78", vec!["agent-a"]);
        daemon.state.lock().expect("lock").fail_stop_after_exit = true;
        let paths = UpgradePaths::from_root(temp.path().join("upgrade-1"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths, &fetcher, &daemon, &systemd_none);
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_FAIL);
        assert_eq!(
            daemon.state.lock().expect("lock").start_calls,
            vec![exe_path.clone()]
        );
        assert!(!daemon.state.lock().expect("lock").daemon_down);

        let daemon2 = MockDaemon::new(exe_path.clone(), 4101, "0.4.78", vec!["agent-a"]);
        {
            let mut st = daemon2.state.lock().expect("lock");
            st.fail_stop_after_exit = true;
            st.fail_start = true;
        }
        let paths2 = UpgradePaths::from_root(temp.path().join("upgrade-2"));
        let systemd_none = MockSystemd::none();
        let engine2 = UpgradeEngine::new(paths2.clone(), &fetcher, &daemon2, &systemd_none);
        let outcome2 = engine2.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome2.exit_code, EXIT_FAIL);
        assert!(outcome2.message.contains("restart failed"));
        assert!(read_recovery_hold(&paths2).expect("read").is_some());
    }

    #[test]
    fn invalid_shutdown_report_surfaces_restart_failure_and_writes_recovery_hold() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 4200, "0.4.78", vec!["agent-a"]);
        {
            let mut st = daemon.state.lock().expect("lock");
            st.invalid_report_mode = true;
            st.fail_start = true;
        }
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &systemd_none);
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_FAIL);
        assert!(
            outcome
                .message
                .contains("keep-agents shutdown validation failed")
        );
        assert!(outcome.message.contains("restart failed"));
        assert!(read_recovery_hold(&paths).expect("read").is_some());
    }

    #[test]
    fn keep_agents_receipt_rejects_partial_retention_and_identity_mismatch() {
        let a = AgentIdentity {
            group_id: "g1".to_owned(),
            actor_id: "agent-a".to_owned(),
            actor_created_at: "2026-12-18T00:00:00Z".to_owned(),
            generation: None,
            owner_id: None,
        };
        let b = AgentIdentity {
            group_id: "g1".to_owned(),
            actor_id: "agent-b".to_owned(),
            actor_created_at: "2026-12-18T00:00:00Z".to_owned(),
            generation: None,
            owner_id: None,
        };

        let mut partial =
            ShutdownReport::new(100, "req-1".to_owned(), ShutdownMode::PreserveAgents);
        partial.retained.push(a.clone());
        let err = validate_keep_agents_report(&partial, &[a.clone(), b.clone()])
            .expect_err("partial retention must fail");
        assert!(err.to_string().contains("g1/agent-b"));

        let mut recreated =
            ShutdownReport::new(100, "req-2".to_owned(), ShutdownMode::PreserveAgents);
        recreated.retained.push(a.clone());
        recreated.retained.push(AgentIdentity {
            actor_created_at: "2026-12-19T00:00:00Z".to_owned(),
            ..b.clone()
        });
        let err2 = validate_keep_agents_report(&recreated, &[a, b])
            .expect_err("changed actor_created_at must fail");
        assert!(err2.to_string().contains("identity-mismatched"));
    }

    #[test]
    fn rollback_triggers_when_actor_name_matches_but_identity_changes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 5500, "0.4.78", vec!["agent-a"]);
        daemon.state.lock().expect("lock").post_swap_identities = Some(vec![AgentIdentity {
            group_id: "g1".to_owned(),
            actor_id: "agent-a".to_owned(),
            actor_created_at: "2026-12-19T00:00:00Z".to_owned(),
            generation: None,
            owner_id: None,
        }]);
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths, &fetcher, &daemon, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_ROLLED_BACK);
        assert_eq!(outcome.status, "rolled_back");
        assert!(outcome.message.contains("identity changed"));
    }

    #[test]
    fn rollback_triggers_on_live_binary_sha_mismatch() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 5600, "0.4.78", vec!["agent-a"]);
        daemon.state.lock().expect("lock").post_swap_sha256 = Some("0".repeat(64));
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths, &fetcher, &daemon, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_ROLLED_BACK);
        assert_eq!(outcome.status, "rolled_back");
        assert!(
            outcome
                .message
                .contains("live daemon binary sha256 mismatch")
        );
    }

    #[test]
    fn recovery_hold_written_when_rollback_stop_fails_or_pid_stays_stale() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 5700, "0.4.78", vec!["agent-a"]);
        {
            let mut st = daemon.state.lock().expect("lock");
            st.post_swap_sha256 = Some("1".repeat(64));
            st.fail_rollback_stop = true;
        }
        let paths = UpgradePaths::from_root(temp.path().join("upgrade-1"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_FAIL);
        assert!(outcome.message.contains("failed to stop unhealthy daemon"));
        assert!(read_recovery_hold(&paths).expect("read").is_some());

        let daemon2 = MockDaemon::new(exe_path.clone(), 5800, "0.4.78", vec!["agent-a"]);
        {
            let mut st = daemon2.state.lock().expect("lock");
            st.post_swap_sha256 = Some("2".repeat(64));
            st.keep_pid_on_rollback = true;
        }
        let paths2 = UpgradePaths::from_root(temp.path().join("upgrade-2"));
        let systemd_none = MockSystemd::none();
        let engine2 = UpgradeEngine::new(paths2.clone(), &fetcher, &daemon2, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let outcome2 = engine2.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome2.exit_code, EXIT_FAIL);
        assert!(
            outcome2
                .message
                .contains("PID did not change from failed pid")
        );
        assert!(read_recovery_hold(&paths2).expect("read").is_some());
    }

    struct MutatingPidFetcher<'a> {
        inner: &'a dyn ReleaseFetcher,
        daemon: &'a MockDaemon,
        new_pid: u32,
    }

    impl ReleaseFetcher for MutatingPidFetcher<'_> {
        fn fetch_releases(&self, repo: &str) -> Result<Vec<cccc_core::upgrade::GitHubRelease>> {
            self.daemon.state.lock().expect("lock").pid = self.new_pid;
            self.inner.fetch_releases(repo)
        }
        fn download_bytes(&self, url: &str) -> Result<Vec<u8>> {
            self.inner.download_bytes(url)
        }
    }

    #[test]
    fn apply_aborts_without_stopping_when_daemon_restarts_during_download() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let inner = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 7000, "0.4.78", vec!["agent-a"]);
        let fetcher = MutatingPidFetcher {
            inner: &inner,
            daemon: &daemon,
            new_pid: 7001,
        };
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths, &fetcher, &daemon, &systemd_none);
        let outcome = engine.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(outcome.exit_code, EXIT_DEFERRED_OR_HELD);
        assert_eq!(outcome.status, "held");
        assert!(
            outcome
                .message
                .contains("daemon changed during upgrade preparation")
        );
        assert!(daemon.state.lock().expect("lock").stop_calls.is_empty());
        assert_eq!(fs::read(&exe_path).expect("read"), b"cccc-binary-0.4.78");
    }

    #[test]
    fn cancel_queued_jobs_only_cancels_owned_job_ids() {
        let systemd = MockSystemd {
            state: Mutex::new(MockSystemdState {
                unit: Some("cccc.service".to_owned()),
                jobs: vec![
                    SystemdJob {
                        id: "501".to_owned(),
                        unit: "cccc.service".to_owned(),
                        job_type: "stop".to_owned(),
                        state: "waiting".to_owned(),
                    },
                    SystemdJob {
                        id: "502".to_owned(),
                        unit: "cccc.service".to_owned(),
                        job_type: "restart".to_owned(),
                        state: "waiting".to_owned(),
                    },
                ],
                ..Default::default()
            }),
            on_start_daemon: None,
        };
        let empty = BTreeSet::new();
        assert!(cancel_queued_stop_or_restart_jobs(&systemd, "cccc.service", &empty).is_empty());
        let mut owned = BTreeSet::new();
        owned.insert("502".to_owned());
        let cancelled = cancel_queued_stop_or_restart_jobs(&systemd, "cccc.service", &owned);
        assert_eq!(cancelled, vec!["502"]);
        assert_eq!(
            systemd.state.lock().expect("lock").cancelled_jobs,
            vec!["502"]
        );
    }

    #[test]
    fn check_and_apply_refuse_downgrade_from_older_release_or_stale_pin() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.80").expect("write old");

        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(b"cccc-binary-0.4.79");
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        let daemon = MockDaemon::new(exe_path.clone(), 8000, "0.4.80", vec!["agent-a"]);
        let paths = UpgradePaths::from_root(temp.path().join("upgrade"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths, &fetcher, &daemon, &systemd_none);

        let chk = engine.run(&base_request(UpgradeMode::Check, Some("v0.4.79")));
        assert_eq!(chk.exit_code, EXIT_FAIL);
        assert!(chk.message.contains("refusing downgrade"));

        let app = engine.run(&base_request(UpgradeMode::Apply, Some("v0.4.79")));
        assert_eq!(app.exit_code, EXIT_FAIL);
        assert!(app.message.contains("refusing downgrade"));
        assert!(daemon.state.lock().expect("lock").stop_calls.is_empty());
    }

    #[test]
    fn check_fails_when_no_live_daemon_or_missing_platform_asset() {
        let temp = tempfile::tempdir().expect("tempdir");
        let missing_exe = temp.path().join("does-not-exist");
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(b"cccc-binary-0.4.79");
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        // No reachable daemon -> snapshot fails, must NOT report up_to_date.
        let bad_daemon = MockDaemon::new(missing_exe, 8100, "0.4.79", vec![]);
        let paths = UpgradePaths::from_root(temp.path().join("u1"));
        let systemd_none = MockSystemd::none();
        let engine = UpgradeEngine::new(paths, &fetcher, &bad_daemon, &systemd_none);
        let chk = engine.run(&base_request(UpgradeMode::Check, None));
        assert_eq!(chk.exit_code, EXIT_FAIL);
        assert_ne!(chk.status, "up_to_date");
        assert!(chk.message.contains("cannot determine live daemon version"));

        // Release missing platform asset -> check must fail, NOT report available.
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write");
        let daemon = MockDaemon::new(exe_path, 8101, "0.4.78", vec![]);
        let mut req = base_request(UpgradeMode::Check, None);
        req.arch = "aarch64".to_owned();
        let paths2 = UpgradePaths::from_root(temp.path().join("u2"));
        let systemd_none = MockSystemd::none();
        let engine2 = UpgradeEngine::new(paths2, &fetcher, &daemon, &systemd_none);
        let chk2 = engine2.run(&req);
        assert_eq!(chk2.exit_code, EXIT_FAIL);
        assert!(
            chk2.message
                .contains("does not contain expected platform asset")
        );
    }

    #[test]
    fn durability_write_failures_surface_in_outcome_and_exit_code() {
        let temp = tempfile::tempdir().expect("tempdir");
        let exe_path = temp.path().join("cccc");
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("write old");

        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let base_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let fetcher = HttpReleaseFetcher::with_api_base(base_url).expect("fetcher");

        // 1. Failed last.json write escalates exit_code to EXIT_FAIL.
        let p_last = UpgradePaths::from_root(temp.path().join("u-last"));
        fs::create_dir_all(&p_last.last_record_file).expect("dir obstacle");
        let d_last = MockDaemon::new(exe_path.clone(), 9000, "0.4.78", vec!["agent-a"]);
        let systemd_none = MockSystemd::none();
        let e_last = UpgradeEngine::new(p_last, &fetcher, &d_last, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let o_last = e_last.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(o_last.exit_code, EXIT_FAIL);
        assert!(o_last.message.contains("failed to persist last.json"));

        // 2. Failed rollback latch write escalates EXIT_ROLLED_BACK -> EXIT_FAIL.
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("rewrite old");
        let p_latch = UpgradePaths::from_root(temp.path().join("u-latch"));
        let d_latch = MockDaemon::new(exe_path.clone(), 9100, "0.4.78", vec!["agent-a"]);
        {
            let mut st = d_latch.state.lock().expect("lock");
            st.post_swap_pid = Some(9100);
            st.create_dir_on_stop = Some(p_latch.rollback_latch_file.clone());
        }
        let systemd_none = MockSystemd::none();
        let e_latch = UpgradeEngine::new(p_latch, &fetcher, &d_latch, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let o_latch = e_latch.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(o_latch.exit_code, EXIT_FAIL);
        assert!(o_latch.message.contains("failed to persist rollback latch"));

        // 3. Failed recovery hold write is surfaced in outcome.message.
        fs::write(&exe_path, b"cccc-binary-0.4.78").expect("rewrite old");
        let p_hold = UpgradePaths::from_root(temp.path().join("u-hold"));
        let d_hold = MockDaemon::new(exe_path.clone(), 9200, "0.4.78", vec!["agent-a"]);
        {
            let mut st = d_hold.state.lock().expect("lock");
            st.post_swap_pid = Some(9200);
            st.fail_restore_version = true;
            st.create_dir_on_stop = Some(p_hold.recovery_hold_file.clone());
        }
        let systemd_none = MockSystemd::none();
        let e_hold = UpgradeEngine::new(p_hold, &fetcher, &d_hold, &systemd_none)
            .with_ready_timeout(Duration::from_secs(2));
        let o_hold = e_hold.run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(o_hold.exit_code, EXIT_FAIL);
        assert!(o_hold.message.contains("failed to persist recovery hold"));
    }

    struct FailingDownloadFetcher {
        fail_releases: bool,
        inner_url: String,
    }

    impl ReleaseFetcher for FailingDownloadFetcher {
        fn fetch_releases(&self, repo: &str) -> Result<Vec<cccc_core::upgrade::GitHubRelease>> {
            if self.fail_releases {
                bail!("simulated release API outage");
            }
            HttpReleaseFetcher::with_api_base(self.inner_url.clone())?.fetch_releases(repo)
        }
        fn download_bytes(&self, _url: &str) -> Result<Vec<u8>> {
            bail!("simulated interrupted archive download")
        }
    }

    #[test]
    fn proof_harness_interrupted_upgrade_at_each_step_leaves_running_daemon() {
        let temp = tempfile::tempdir().expect("tempdir");
        let old_bytes = b"cccc-binary-0.4.78";
        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let good_url = build_fake_server(asset_name, archive.clone(), sums, "v0.4.79");
        let bad_sums_url = build_fake_server(
            asset_name,
            archive,
            format!("{}  {asset_name}\n", "0".repeat(64)),
            "v0.4.79",
        );

        // Step 1: interrupted download -> daemon still running on 0.4.78, disk untouched.
        {
            let exe = temp.path().join("cccc-step-dl");
            fs::write(&exe, old_bytes).expect("write");
            let daemon = MockDaemon::new(exe.clone(), 10001, "0.4.78", vec!["agent-a", "agent-b"]);
            let fetcher = FailingDownloadFetcher {
                fail_releases: false,
                inner_url: good_url.clone(),
            };
            let paths = UpgradePaths::from_root(temp.path().join("p-dl"));
            let out = UpgradeEngine::new(paths, &fetcher, &daemon, &MockSystemd::none())
                .run(&base_request(UpgradeMode::Apply, None));
            assert_eq!(out.exit_code, EXIT_FAIL);
            let snap = daemon.snapshot().expect("running");
            assert_eq!(snap.version, "0.4.78");
            assert_eq!(snap.running_agents, vec!["agent-a", "agent-b"]);
            assert_eq!(fs::read(&exe).expect("read"), old_bytes);
        }

        // Step 2: verification failure (bad SHA256SUMS) -> daemon untouched on 0.4.78.
        {
            let exe = temp.path().join("cccc-step-verify");
            fs::write(&exe, old_bytes).expect("write");
            let daemon = MockDaemon::new(exe.clone(), 10002, "0.4.78", vec!["agent-a"]);
            let fetcher = HttpReleaseFetcher::with_api_base(bad_sums_url).expect("fetcher");
            let paths = UpgradePaths::from_root(temp.path().join("p-verify"));
            let out = UpgradeEngine::new(paths, &fetcher, &daemon, &MockSystemd::none())
                .run(&base_request(UpgradeMode::Apply, None));
            assert_eq!(out.exit_code, EXIT_FAIL);
            let snap = daemon.snapshot().expect("running");
            assert_eq!(snap.version, "0.4.78");
            assert_eq!(fs::read(&exe).expect("read"), old_bytes);
        }

        // Step 3: stop failure -> daemon still running on 0.4.78, disk untouched.
        {
            let exe = temp.path().join("cccc-step-stop");
            fs::write(&exe, old_bytes).expect("write");
            let daemon = MockDaemon::new(exe.clone(), 10003, "0.4.78", vec!["agent-a"]);
            daemon.state.lock().expect("lock").fail_stop = true;
            let fetcher = HttpReleaseFetcher::with_api_base(good_url.clone()).expect("fetcher");
            let paths = UpgradePaths::from_root(temp.path().join("p-stop"));
            let out = UpgradeEngine::new(paths, &fetcher, &daemon, &MockSystemd::none())
                .run(&base_request(UpgradeMode::Apply, None));
            assert_eq!(out.exit_code, EXIT_FAIL);
            let snap = daemon.snapshot().expect("running");
            assert_eq!(snap.version, "0.4.78");
            assert_eq!(fs::read(&exe).expect("read"), old_bytes);
        }

        // Step 4: post-swap health failure -> automatic rollback restores 0.4.78 + latch.
        {
            let exe = temp.path().join("cccc-step-health");
            fs::write(&exe, old_bytes).expect("write");
            let daemon = MockDaemon::new(exe.clone(), 10004, "0.4.78", vec!["agent-a", "agent-b"]);
            daemon.state.lock().expect("lock").post_swap_agents = Some(vec!["agent-a".to_owned()]);
            let fetcher = HttpReleaseFetcher::with_api_base(good_url).expect("fetcher");
            let paths = UpgradePaths::from_root(temp.path().join("p-health"));
            let out = UpgradeEngine::new(paths.clone(), &fetcher, &daemon, &MockSystemd::none())
                .with_ready_timeout(Duration::from_secs(2))
                .run(&base_request(UpgradeMode::Apply, None));
            assert_eq!(out.exit_code, EXIT_ROLLED_BACK);
            let snap = daemon.snapshot().expect("running after rollback");
            assert_eq!(snap.version, "0.4.78");
            assert_eq!(fs::read(&exe).expect("read"), old_bytes);
            assert!(read_rollback_latch(&paths).expect("read latch").is_some());
        }
    }

    #[test]
    fn proof_harness_repeated_partial_fleet_runs_converge_without_thrashing() {
        let temp = tempfile::tempdir().expect("tempdir");
        let old_bytes = b"cccc-binary-0.4.78";
        let new_bytes = b"cccc-binary-0.4.79";
        let asset_name = "cccc-v0.4.79-x86_64-unknown-linux-gnu.tar.gz";
        let archive = make_tar_gz_binary(new_bytes);
        let sums = format!("{}  {asset_name}\n", sha256_hex(&archive));
        let good_url = build_fake_server(asset_name, archive, sums, "v0.4.79");
        let good_fetcher = HttpReleaseFetcher::with_api_base(good_url.clone()).expect("fetcher");
        let transient_fetcher = FailingDownloadFetcher {
            fail_releases: true,
            inner_url: good_url,
        };

        // Host A: healthy on tick 1 -> applied, then up_to_date with 0 stops on tick 2.
        let exe_a = temp.path().join("host-a-cccc");
        fs::write(&exe_a, old_bytes).expect("write");
        let daemon_a = MockDaemon::new(exe_a.clone(), 11001, "0.4.78", vec!["agent-a"]);
        let paths_a = UpgradePaths::from_root(temp.path().join("home-a"));

        // Host B: fails transiently on tick 1, converges to 0.4.79 on tick 2.
        let exe_b = temp.path().join("host-b-cccc");
        fs::write(&exe_b, old_bytes).expect("write");
        let daemon_b = MockDaemon::new(exe_b.clone(), 11002, "0.4.78", vec!["agent-b"]);
        let paths_b = UpgradePaths::from_root(temp.path().join("home-b"));

        // Host C: fails health check on tick 1 -> rolled back + latched; stays held on tick 2.
        let exe_c = temp.path().join("host-c-cccc");
        fs::write(&exe_c, old_bytes).expect("write");
        let daemon_c = MockDaemon::new(exe_c.clone(), 11003, "0.4.78", vec!["agent-c"]);
        daemon_c.state.lock().expect("lock").post_swap_version = Some("0.4.78".to_owned());
        let paths_c = UpgradePaths::from_root(temp.path().join("home-c"));

        // Tick 1 across the 3-host fleet.
        let a1 = UpgradeEngine::new(
            paths_a.clone(),
            &good_fetcher,
            &daemon_a,
            &MockSystemd::none(),
        )
        .with_ready_timeout(Duration::from_secs(2))
        .run(&base_request(UpgradeMode::Apply, None));
        let b1 = UpgradeEngine::new(
            paths_b.clone(),
            &transient_fetcher,
            &daemon_b,
            &MockSystemd::none(),
        )
        .run(&base_request(UpgradeMode::Apply, None));
        let c1 = UpgradeEngine::new(
            paths_c.clone(),
            &good_fetcher,
            &daemon_c,
            &MockSystemd::none(),
        )
        .with_ready_timeout(Duration::from_secs(2))
        .run(&base_request(UpgradeMode::Apply, None));
        assert_eq!(a1.status, "applied");
        assert_eq!(b1.exit_code, EXIT_FAIL);
        assert_eq!(c1.exit_code, EXIT_ROLLED_BACK);

        // Tick 2: A stays up_to_date (no extra stop), B converges to applied, C stays latched/held.
        let stops_a_before = daemon_a.state.lock().expect("lock").stop_calls.len();
        let a2 = UpgradeEngine::new(paths_a, &good_fetcher, &daemon_a, &MockSystemd::none())
            .run(&base_request(UpgradeMode::Apply, None));
        let b2 = UpgradeEngine::new(paths_b, &good_fetcher, &daemon_b, &MockSystemd::none())
            .with_ready_timeout(Duration::from_secs(2))
            .run(&base_request(UpgradeMode::Apply, None));
        let c2 = UpgradeEngine::new(paths_c, &good_fetcher, &daemon_c, &MockSystemd::none())
            .run(&base_request(UpgradeMode::Apply, None));

        assert_eq!(a2.status, "up_to_date");
        assert_eq!(
            daemon_a.state.lock().expect("lock").stop_calls.len(),
            stops_a_before
        );
        assert_eq!(b2.status, "applied");
        assert_eq!(
            daemon_b.snapshot().expect("b").running_agents,
            vec!["agent-b"]
        );
        assert_eq!(c2.exit_code, EXIT_DEFERRED_OR_HELD);
        assert_eq!(c2.status, "held");
        assert_eq!(daemon_c.snapshot().expect("c").version, "0.4.78");
    }
}
