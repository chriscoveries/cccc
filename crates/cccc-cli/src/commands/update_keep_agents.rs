//! Service-aware `cccc update --keep-agents` orchestration.
//!
//! Runs the documented keep-agents update flow as one non-interactive command,
//! reusing `DaemonClient::request_preserving_shutdown` and
//! `KeepDecision`/`KeepRefusal` from the attended-update path while handling
//! systemd-managed daemons (`Restart=always`, `KillMode=control-group`,
//! transient unit handoff, post-swap `MainPID` + exe SHA-256 identity checks,
//! rollback, and recovery holds).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::args::{ReleaseChannelArg, UpdateArgs};
use crate::commands::common::call;
use crate::daemon_lifecycle::DAEMON_SHUTDOWN_TIMEOUT;
use crate::daemon_takeover;
use crate::update_host::SelfCheck;
use anyhow::{Context, Result, bail};
use cccc_client::DaemonClient;
use cccc_client::attended_update::PreservationStopReply;
use cccc_core::HomeLayout;
use cccc_core::attended_update::BuildIdentity;
use cccc_core::update_capabilities::{KeepDecision, UpdateCandidate};
use cccc_core::update_hold::{
    RecoveryHold, SHA256SUMS_ASSET_NAME, check_recovery_hold_message, extract_binary_from_archive,
    platform_asset_name, sha256_file, sha256_hex, verify_bytes_against_sha256sums,
    write_atomic_fsync_preserving_mode, write_recovery_hold,
};
use cccc_daemon::DetachedDaemon;
use serde_json::{Value, json};

use super::systemd::{
    DetachedUnitSpec, SystemctlClient, SystemdControl, SystemdUnitInfo,
    cancel_queued_stop_or_restart_jobs,
};
use super::{
    RELEASE_REPOSITORY, channel_name, effective_channel, latest_channel_version, should_install,
};

/// 6 attempts spread over ~20s to absorb transient load hiccups where status/ping
/// IPC briefly returns `pid: None` or `running: false`.
pub(crate) const DEFAULT_PROBE_BACKOFFS_MS: &[u64] = &[0, 500, 1500, 3000, 5000, 10_000];
const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(30);
const SELF_CHECK_TIMEOUT: Duration = Duration::from_secs(20);
const SELF_CHECK_MAX_BYTES: usize = 64 * 1024;
const GITHUB_RELEASES_BASE: &str = "https://github.com";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IdentityProbeReply {
    pub running: bool,
    pub pid: Option<u32>,
    pub version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerifiedIdentity {
    pub pid: u32,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProbeError {
    Unavailable(String),
    PidMismatch { expected: u32, observed: u32 },
}

impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(r) => write!(f, "daemon identity probe unavailable: {r}"),
            Self::PidMismatch { expected, observed } => {
                write!(
                    f,
                    "daemon PID mismatch: expected {expected}, observed {observed}"
                )
            }
        }
    }
}

impl std::error::Error for ProbeError {}

/// Probes daemon identity with bounded backoff. Treats `running == false`,
/// `pid == None`, or transient IPC errors as unavailable and retries. Only a
/// non-null PID differing from `expected_pid` fails immediately as a mismatch.
pub(crate) fn probe_identity_with_retry<F>(
    expected_pid: Option<u32>,
    backoffs_ms: &[u64],
    mut probe: F,
) -> Result<VerifiedIdentity, ProbeError>
where
    F: FnMut() -> Result<IdentityProbeReply>,
{
    let schedule = if backoffs_ms.is_empty() {
        &[0u64][..]
    } else {
        backoffs_ms
    };
    let mut last_reason = String::from("no probe attempts executed");
    for (attempt, delay_ms) in schedule.iter().copied().enumerate() {
        if attempt > 0 && delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
        match probe() {
            Ok(reply) => {
                if let Some(pid) = reply.pid {
                    if let Some(expected) = expected_pid
                        && pid != expected
                    {
                        return Err(ProbeError::PidMismatch {
                            expected,
                            observed: pid,
                        });
                    }
                    if reply.running {
                        let version = reply.version.unwrap_or_default();
                        if !version.is_empty() {
                            return Ok(VerifiedIdentity { pid, version });
                        }
                        last_reason = format!("daemon pid {pid} returned empty version");
                    } else {
                        last_reason = format!("daemon reported running=false for pid {pid}");
                    }
                } else {
                    last_reason =
                        format!("daemon reported running={} with pid=None", reply.running);
                }
            }
            Err(err) => last_reason = format!("{err:#}"),
        }
    }
    Err(ProbeError::Unavailable(last_reason))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DaemonSnapshot {
    pub pid: u32,
    pub exe_path: PathBuf,
    pub binary_sha256: String,
    pub version: String,
    pub agent_keys: Vec<String>,
}

#[derive(Debug)]
pub(crate) enum StopOutcome {
    Stopped,
    Refused(KeepDecision),
    Failed { delivered: bool, detail: String },
}

pub(crate) trait DaemonOps: Send + Sync {
    fn probe_identity(&self) -> Result<IdentityProbeReply>;
    fn resolve_exe_and_hash(&self, pid: u32) -> Result<(PathBuf, String)>;
    fn list_running_agents(&self) -> Result<Vec<String>>;
    fn request_preserving_shutdown(
        &self,
        expected_pid: u32,
        transaction: &str,
        candidate: &UpdateCandidate,
    ) -> StopOutcome;
    fn start_daemon(&self, exe_path: &Path) -> Result<()>;
}

struct LiveDaemonOps {
    home: HomeLayout,
    handle: tokio::runtime::Handle,
}

impl LiveDaemonOps {
    fn client(&self) -> DaemonClient {
        DaemonClient::new(self.home.clone())
    }
}

impl DaemonOps for LiveDaemonOps {
    fn probe_identity(&self) -> Result<IdentityProbeReply> {
        let client = self.client();
        self.handle.block_on(async {
            let resp = call(&client, "ping", json!({})).await?;
            if !resp.ok {
                return Ok(IdentityProbeReply {
                    running: false,
                    pid: None,
                    version: None,
                });
            }
            let running = resp
                .result
                .get("running")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let pid = resp
                .result
                .get("pid")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let version = resp
                .result
                .get("version")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned);
            Ok(IdentityProbeReply {
                running,
                pid,
                version,
            })
        })
    }

    fn resolve_exe_and_hash(&self, pid: u32) -> Result<(PathBuf, String)> {
        #[cfg(target_os = "linux")]
        let (exe_path, hash_source) = {
            let proc_exe = PathBuf::from(format!("/proc/{pid}/exe"));
            let raw = std::fs::read_link(&proc_exe)
                .with_context(|| format!("failed to read {}", proc_exe.display()))?;
            let path = raw
                .to_str()
                .and_then(|s| s.strip_suffix(" (deleted)"))
                .map(PathBuf::from)
                .unwrap_or(raw);
            (path, proc_exe)
        };
        #[cfg(not(target_os = "linux"))]
        let (exe_path, hash_source) = {
            let _ = pid;
            let path = std::env::current_exe().context("failed to resolve cccc executable")?;
            (path.clone(), path)
        };
        let digest = sha256_file(&hash_source)
            .with_context(|| format!("failed to hash daemon binary {}", hash_source.display()))?;
        Ok((exe_path, digest))
    }

    fn list_running_agents(&self) -> Result<Vec<String>> {
        let client = self.client();
        self.handle.block_on(async {
            let groups = call(&client, "groups", json!({})).await?;
            if !groups.ok {
                bail!("failed to list groups from daemon");
            }
            let mut keys = Vec::new();
            for group in groups
                .result
                .get("groups")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let Some(group_id) = group.get("group_id").and_then(Value::as_str) else {
                    continue;
                };
                let actors = call(&client, "actor_list", json!({"group_id": group_id})).await?;
                if !actors.ok {
                    continue;
                }
                for actor in actors
                    .result
                    .get("actors")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if !actor
                        .get("running")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                    {
                        continue;
                    }
                    let id = actor
                        .get("id")
                        .or_else(|| actor.get("actor_id"))
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if !id.is_empty() {
                        keys.push(format!("{group_id}:{id}"));
                    }
                }
            }
            keys.sort();
            Ok(keys)
        })
    }

    fn request_preserving_shutdown(
        &self,
        expected_pid: u32,
        transaction: &str,
        candidate: &UpdateCandidate,
    ) -> StopOutcome {
        let client = self.client();
        let home = self.home.clone();
        let request_id = uuid::Uuid::new_v4().to_string();
        self.handle.block_on(async {
            match client
                .request_preserving_shutdown(expected_pid, &request_id, transaction, candidate)
                .await
            {
                Ok(PreservationStopReply::Refused(decision)) => StopOutcome::Refused(decision),
                Ok(PreservationStopReply::Requested { .. }) => {
                    if let Err(err) =
                        daemon_takeover::wait_for_lock_release(&home, DAEMON_SHUTDOWN_TIMEOUT).await
                    {
                        return StopOutcome::Failed {
                            delivered: true,
                            detail: format!("daemon did not release lock after stop: {err:#}"),
                        };
                    }
                    if let Ok(Some(report)) = cccc_daemon::session_owner::read_shutdown_report(
                        &home,
                        expected_pid,
                        Some(&request_id),
                    ) && report.daemon_pid != expected_pid
                    {
                        return StopOutcome::Failed {
                            delivered: true,
                            detail: format!(
                                "shutdown receipt PID mismatch: expected {expected_pid}, got {}",
                                report.daemon_pid
                            ),
                        };
                    }
                    StopOutcome::Stopped
                }
                Err(err) => StopOutcome::Failed {
                    delivered: true,
                    detail: format!("keep-agents shutdown request failed: {err}"),
                },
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
}

#[derive(Debug, Clone)]
pub(crate) struct StagedRelease {
    pub version: String,
    pub binary_bytes: Vec<u8>,
    pub binary_sha256: String,
    pub candidate: UpdateCandidate,
}

pub(crate) struct KeepAgentsUpdater<'a> {
    home: &'a HomeLayout,
    daemon: &'a dyn DaemonOps,
    systemd: &'a dyn SystemdControl,
    probe_backoffs_ms: &'a [u64],
    ready_timeout: Duration,
    poll_interval: Duration,
}

impl<'a> KeepAgentsUpdater<'a> {
    pub(crate) fn new(
        home: &'a HomeLayout,
        daemon: &'a dyn DaemonOps,
        systemd: &'a dyn SystemdControl,
    ) -> Self {
        Self {
            home,
            daemon,
            systemd,
            probe_backoffs_ms: DEFAULT_PROBE_BACKOFFS_MS,
            ready_timeout: DEFAULT_READY_TIMEOUT,
            poll_interval: Duration::from_millis(250),
        }
    }

    #[cfg(test)]
    fn with_test_timings(
        mut self,
        probe_backoffs_ms: &'a [u64],
        ready_timeout: Duration,
        poll_interval: Duration,
    ) -> Self {
        self.probe_backoffs_ms = probe_backoffs_ms;
        self.ready_timeout = ready_timeout;
        self.poll_interval = poll_interval;
        self
    }

    fn snapshot(&self, expected_pid: Option<u32>) -> Result<DaemonSnapshot> {
        let identity = probe_identity_with_retry(expected_pid, self.probe_backoffs_ms, || {
            self.daemon.probe_identity()
        })?;
        let (exe_path, binary_sha256) = self.daemon.resolve_exe_and_hash(identity.pid)?;
        let agent_keys = self.daemon.list_running_agents()?;
        Ok(DaemonSnapshot {
            pid: identity.pid,
            exe_path,
            binary_sha256,
            version: identity.version,
            agent_keys,
        })
    }

    fn wait_for_daemon(&self, exclude_pid: Option<u32>) -> Result<DaemonSnapshot> {
        let deadline = Instant::now() + self.ready_timeout;
        let mut last_error: String;
        loop {
            match probe_identity_with_retry(None, self.probe_backoffs_ms, || {
                self.daemon.probe_identity()
            }) {
                Ok(id) if exclude_pid != Some(id.pid) => {
                    let (exe_path, binary_sha256) = self.daemon.resolve_exe_and_hash(id.pid)?;
                    let agent_keys = self.daemon.list_running_agents()?;
                    return Ok(DaemonSnapshot {
                        pid: id.pid,
                        exe_path,
                        binary_sha256,
                        version: id.version,
                        agent_keys,
                    });
                }
                Ok(id) => last_error = format!("daemon still reports previous PID {}", id.pid),
                Err(err) => last_error = err.to_string(),
            }
            if Instant::now() >= deadline {
                bail!("timed out waiting for restarted daemon: {last_error}");
            }
            std::thread::sleep(self.poll_interval);
        }
    }

    fn restart_daemon_only(&self, exe_path: &Path, systemd_unit: Option<&str>) -> Result<()> {
        if let Some(unit) = systemd_unit {
            let needs_start = self
                .systemd
                .inspect_unit(unit)
                .map(|i| {
                    matches!(
                        i.active_state.as_str(),
                        "inactive" | "failed" | "deactivating" | ""
                    )
                })
                .unwrap_or(true);
            if needs_start {
                self.systemd.start_unit(unit)?;
            }
            return Ok(());
        }
        self.daemon.start_daemon(exe_path)
    }

    fn verify_post_swap(
        &self,
        pre: &DaemonSnapshot,
        release: &StagedRelease,
        systemd_unit: Option<&str>,
        pre_n_restarts: Option<u32>,
    ) -> Result<DaemonSnapshot> {
        let post = self.wait_for_daemon(Some(pre.pid))?;
        verify_snapshot_identity(&post, &release.version, &release.binary_sha256)?;
        let post_agents: BTreeSet<&str> = post.agent_keys.iter().map(String::as_str).collect();
        let missing: Vec<&str> = pre
            .agent_keys
            .iter()
            .map(String::as_str)
            .filter(|k| !post_agents.contains(k))
            .collect();
        if !missing.is_empty() {
            bail!(
                "preserved agents missing after restart: {}",
                missing.join(", ")
            );
        }
        if let Some(unit) = systemd_unit {
            let info = self.systemd.inspect_unit(unit)?;
            verify_unit_identity(&info, unit, post.pid, pre_n_restarts)?;
        }
        Ok(post)
    }

    #[allow(clippy::too_many_arguments)]
    fn rollback_or_hold(
        &self,
        attempt_id: &str,
        pre: &DaemonSnapshot,
        failed_version: &str,
        backup_path: &Path,
        systemd_unit: Option<&str>,
        stop_delivered: bool,
        candidate: &UpdateCandidate,
        failure_reason: &str,
    ) -> anyhow::Error {
        if let Some(unit) = systemd_unit {
            let _ = cancel_queued_stop_or_restart_jobs(self.systemd, unit);
        }
        let unhealthy_pid = self
            .daemon
            .probe_identity()
            .ok()
            .and_then(|r| if r.running { r.pid } else { None })
            .filter(|&pid| pid != pre.pid);
        if let Some(pid) = unhealthy_pid {
            let _ = self
                .daemon
                .request_preserving_shutdown(pid, attempt_id, candidate);
        }

        let restore_and_verify = read_verified_bytes(backup_path, &pre.binary_sha256)
            .and_then(|bytes| write_verified_binary(&pre.exe_path, &bytes, &pre.binary_sha256))
            .and_then(|()| self.restart_daemon_only(&pre.exe_path, systemd_unit))
            .and_then(|()| {
                let exclude = unhealthy_pid.or(stop_delivered.then_some(pre.pid));
                let restored = self.wait_for_daemon(exclude)?;
                if stop_delivered && restored.pid == pre.pid {
                    bail!("recovered daemon still reports pre-stop PID {}", pre.pid);
                }
                verify_snapshot_identity(&restored, &pre.version, &pre.binary_sha256)?;
                if let Some(unit) = systemd_unit {
                    let info = self.systemd.inspect_unit(unit)?;
                    verify_unit_identity(&info, unit, restored.pid, None)?;
                }
                Ok(())
            });

        match restore_and_verify {
            Ok(()) => anyhow::anyhow!(
                "update to {failed_version} failed ({failure_reason}); rolled back to {}",
                pre.version
            ),
            Err(rollback_err) => {
                let hold = RecoveryHold::now(
                    format!(
                        "update to {failed_version} failed ({failure_reason}) and rollback verification failed ({rollback_err})"
                    ),
                    Some(attempt_id.to_owned()),
                    Some(failed_version.to_owned()),
                );
                let note = match write_recovery_hold(self.home, &hold) {
                    Ok(()) => "recovery hold written".to_owned(),
                    Err(err) => format!("failed to write recovery hold: {err}"),
                };
                anyhow::anyhow!(
                    "update to {failed_version} failed ({failure_reason}); rollback failed ({rollback_err}); {note}"
                )
            }
        }
    }

    pub(crate) fn apply(
        &self,
        release: &StagedRelease,
        channel: Option<ReleaseChannelArg>,
        detached_already: bool,
    ) -> Result<DaemonSnapshot> {
        if let Some(msg) = check_recovery_hold_message(self.home) {
            bail!("{msg}");
        }
        let pre = self.snapshot(None)?;
        let systemd_unit = self.systemd.detect_unit(pre.pid);
        let unit_info = match systemd_unit.as_deref() {
            Some(unit) => Some(self.systemd.inspect_unit(unit)?),
            None => None,
        };

        // KillMode=control-group takes every process in the unit's cgroup
        // down with the daemon — retained agents included — and detaching
        // only this updater cannot save them. Refuse before any binary
        // write or shutdown. An empty KillMode is unreadable and refuses
        // the same way (is_control_group_kill_mode treats it as such).
        if let Some(info) = unit_info.as_ref()
            && info.kill_mode.is_empty()
        {
            bail!(
                "refusing update: KillMode of {} is unreadable (empty); \
                 set KillMode=process and run: systemctl daemon-reload",
                info.unit
            );
        }
        if let Some(info) = unit_info.as_ref()
            && info.is_control_group_kill_mode()
        {
            bail!(
                "refusing update: {} uses KillMode=control-group, which kills \
                 retained agents when the daemon exits; set KillMode=process \
                 and run: systemctl daemon-reload",
                info.unit
            );
        }

        if let Some(info) = unit_info.as_ref()
            && !detached_already
            && self.systemd.caller_in_unit(&info.unit)
        {
            let spec = build_detached_unit_spec(info, &pre.exe_path, self.home, channel);
            self.systemd.run_detached_unit(&spec).with_context(|| {
                format!(
                    "cannot start the detached update unit while running inside \
                         {}; run `cccc update --keep-agents` from a shell outside the \
                         service (for example over SSH or at the console)",
                    info.unit
                )
            })?;
            return self.snapshot(None);
        }

        let attempt_id = uuid::Uuid::new_v4().to_string();
        let backup_path = pre.exe_path.with_extension("prev");
        let old_bytes = read_verified_bytes(&pre.exe_path, &pre.binary_sha256)?;
        write_verified_binary(&backup_path, &old_bytes, &pre.binary_sha256)?;

        let restart_always = unit_info
            .as_ref()
            .is_some_and(SystemdUnitInfo::is_restart_always);
        let pre_n_restarts = unit_info.as_ref().map(|u| u.n_restarts);

        let _ = probe_identity_with_retry(Some(pre.pid), self.probe_backoffs_ms, || {
            self.daemon.probe_identity()
        })
        .context("daemon identity changed before update swap")?;

        if restart_always {
            if let Some(unit) = systemd_unit.as_deref() {
                let _ = cancel_queued_stop_or_restart_jobs(self.systemd, unit);
            }
            write_verified_binary(&pre.exe_path, &release.binary_bytes, &release.binary_sha256)?;
        }

        match self
            .daemon
            .request_preserving_shutdown(pre.pid, &attempt_id, &release.candidate)
        {
            StopOutcome::Refused(decision) => {
                if restart_always {
                    if let Some(unit) = systemd_unit.as_deref() {
                        let _ = cancel_queued_stop_or_restart_jobs(self.systemd, unit);
                    }
                    let _ = write_verified_binary(&pre.exe_path, &old_bytes, &pre.binary_sha256);
                }
                bail!("{}", format_keep_refusal(&decision));
            }
            StopOutcome::Failed { delivered, detail } => {
                if restart_always || delivered {
                    return Err(self.rollback_or_hold(
                        &attempt_id,
                        &pre,
                        &release.version,
                        &backup_path,
                        systemd_unit.as_deref(),
                        delivered,
                        &release.candidate,
                        &detail,
                    ));
                }
                bail!("{detail}");
            }
            StopOutcome::Stopped => {}
        }

        if !restart_always
            && let Err(err) =
                write_verified_binary(&pre.exe_path, &release.binary_bytes, &release.binary_sha256)
                    .and_then(|()| self.restart_daemon_only(&pre.exe_path, systemd_unit.as_deref()))
        {
            return Err(self.rollback_or_hold(
                &attempt_id,
                &pre,
                &release.version,
                &backup_path,
                systemd_unit.as_deref(),
                true,
                &release.candidate,
                &format!("{err:#}"),
            ));
        }

        match self.verify_post_swap(&pre, release, systemd_unit.as_deref(), pre_n_restarts) {
            Ok(post) => Ok(post),
            Err(err) => Err(self.rollback_or_hold(
                &attempt_id,
                &pre,
                &release.version,
                &backup_path,
                systemd_unit.as_deref(),
                true,
                &release.candidate,
                &format!("post-swap verification failed: {err:#}"),
            )),
        }
    }
}

fn verify_snapshot_identity(
    snap: &DaemonSnapshot,
    expected_version: &str,
    expected_sha256: &str,
) -> Result<()> {
    if snap.version != expected_version {
        bail!(
            "daemon version mismatch: expected {expected_version}, got {}",
            snap.version
        );
    }
    if snap.binary_sha256 != expected_sha256 {
        bail!(
            "daemon executable sha256 mismatch: expected {expected_sha256}, got {}",
            snap.binary_sha256
        );
    }
    Ok(())
}

fn verify_unit_identity(
    info: &SystemdUnitInfo,
    unit: &str,
    daemon_pid: u32,
    pre_n_restarts: Option<u32>,
) -> Result<()> {
    if info.active_state != "active" {
        bail!(
            "systemd unit {unit} is not active (ActiveState={})",
            info.active_state
        );
    }
    if info.main_pid != daemon_pid {
        bail!(
            "systemd unit {unit} MainPID={} does not match daemon PID {daemon_pid}",
            info.main_pid
        );
    }
    if let Some(before) = pre_n_restarts
        && info.n_restarts > before.saturating_add(1)
    {
        bail!(
            "systemd unit {unit} restarted unexpectedly (NRestarts={}, pre-swap={before})",
            info.n_restarts
        );
    }
    Ok(())
}

fn format_keep_refusal(decision: &KeepDecision) -> String {
    let reasons: Vec<String> = decision
        .refusals
        .iter()
        .map(|r| format!("{}: {}", r.code, r.message))
        .collect();
    if reasons.is_empty() {
        "running daemon refused keep-agents update; nothing was stopped".to_owned()
    } else {
        format!(
            "running daemon refused keep-agents update; nothing was stopped ({})",
            reasons.join("; ")
        )
    }
}

fn build_detached_unit_spec(
    unit_info: &SystemdUnitInfo,
    exe_path: &Path,
    home: &HomeLayout,
    channel: Option<ReleaseChannelArg>,
) -> DetachedUnitSpec {
    let short_id = uuid::Uuid::new_v4().simple().to_string();
    let user_manager = unit_info.control_group.contains("/user.slice/");
    let run_as_user = (!user_manager && !unit_info.user.is_empty()).then(|| unit_info.user.clone());
    let mut argv = vec![
        exe_path.to_string_lossy().into_owned(),
        "update".to_owned(),
        "--keep-agents".to_owned(),
        "--detached-keep-agents".to_owned(),
    ];
    if let Some(ch) = channel {
        argv.push("--channel".to_owned());
        argv.push(channel_name(ch).to_owned());
    }
    DetachedUnitSpec {
        name: format!("cccc-update-{}", &short_id[..8]),
        user_manager,
        run_as_user,
        env: vec![(
            "CCCC_HOME".to_owned(),
            home.root().to_string_lossy().into_owned(),
        )],
        argv,
    }
}

fn read_verified_bytes(path: &Path, expected_sha256: &str) -> Result<Vec<u8>> {
    let bytes =
        std::fs::read(path).with_context(|| format!("failed to read {}", path.display()))?;
    let actual = sha256_hex(&bytes);
    if actual != expected_sha256 {
        bail!(
            "binary digest mismatch for {}: expected {expected_sha256}, got {actual}",
            path.display()
        );
    }
    Ok(bytes)
}

fn write_verified_binary(target: &Path, bytes: &[u8], expected_sha256: &str) -> Result<()> {
    write_atomic_fsync_preserving_mode(target, bytes)
        .with_context(|| format!("failed to write {}", target.display()))?;
    let on_disk =
        sha256_file(target).with_context(|| format!("failed to hash {}", target.display()))?;
    if on_disk != expected_sha256 {
        bail!(
            "on-disk digest mismatch for {}: expected {expected_sha256}, got {on_disk}",
            target.display()
        );
    }
    Ok(())
}

fn inspect_staged_candidate(binary_bytes: &[u8]) -> Result<UpdateCandidate> {
    let dir = tempfile::tempdir().context("failed to create staging directory for self-check")?;
    let staged = dir
        .path()
        .join(if cfg!(windows) { "cccc.exe" } else { "cccc" });
    write_atomic_fsync_preserving_mode(&staged, binary_bytes)?;
    let mut command = cccc_runtime::background_command(&staged);
    command.args(["update", "--self-check"]);
    let output = cccc_runtime::capture_command_blocking(
        &mut command,
        None,
        SELF_CHECK_TIMEOUT,
        SELF_CHECK_MAX_BYTES,
    )
    .context("failed to run staged binary self-check")?;
    if !output.status.success() {
        bail!(
            "staged binary `update --self-check` failed (status {}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let check: SelfCheck = serde_json::from_slice(&output.stdout)
        .context("failed to parse staged --self-check JSON")?;
    Ok(UpdateCandidate {
        build: BuildIdentity {
            version: check.version,
            source_id: check.build.source_id,
        },
        capabilities: check.capabilities,
    })
}

async fn fetch_bytes(client: &reqwest::Client, url: &str) -> Result<Vec<u8>> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {url}"))?;
    if !resp.status().is_success() {
        bail!("request {url} returned HTTP {}", resp.status());
    }
    Ok(resp.bytes().await?.to_vec())
}

async fn download_and_stage_release(version: &str) -> Result<StagedRelease> {
    let tag = if version.starts_with('v') {
        version.to_owned()
    } else {
        format!("v{version}")
    };
    let asset_name = platform_asset_name(&tag, std::env::consts::OS, std::env::consts::ARCH)?;
    let base = std::env::var("CCCC_RELEASE_DOWNLOAD_BASE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| {
            format!("{GITHUB_RELEASES_BASE}/{RELEASE_REPOSITORY}/releases/download")
        });
    let base = base.trim_end_matches('/');
    let client = reqwest::Client::builder()
        .user_agent(format!("cccc-update/{}", crate::PRODUCT_VERSION))
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .build()
        .context("failed to build HTTP client")?;

    let sums_bytes = fetch_bytes(&client, &format!("{base}/{tag}/{SHA256SUMS_ASSET_NAME}")).await?;
    let sums_text = String::from_utf8(sums_bytes).context("SHA256SUMS is not valid UTF-8")?;
    let archive_bytes = fetch_bytes(&client, &format!("{base}/{tag}/{asset_name}")).await?;
    let _ = verify_bytes_against_sha256sums(&asset_name, &archive_bytes, &sums_text)?;
    let binary_bytes = extract_binary_from_archive(&asset_name, &archive_bytes)?;
    let binary_sha256 = sha256_hex(&binary_bytes);
    let bytes_for_check = binary_bytes.clone();
    let candidate =
        tokio::task::spawn_blocking(move || inspect_staged_candidate(&bytes_for_check)).await??;
    Ok(StagedRelease {
        version: version.trim_start_matches('v').to_owned(),
        binary_bytes,
        binary_sha256,
        candidate,
    })
}

pub(crate) async fn run(home: &HomeLayout, args: UpdateArgs) -> Result<()> {
    if let Some(msg) = check_recovery_hold_message(home) {
        bail!("{msg}");
    }
    let channel = effective_channel(args.channel);
    let version = latest_channel_version(channel).await?;
    if !should_install(crate::PRODUCT_VERSION, &version, args.channel)? {
        println!(
            "CCCC {} is already current on the {} channel.",
            crate::PRODUCT_VERSION,
            channel_name(channel)
        );
        return Ok(());
    }
    let staged = download_and_stage_release(&version).await?;
    let home_cloned = home.clone();
    let handle = tokio::runtime::Handle::current();
    let (requested_channel, detached_already) = (args.channel, args.detached_keep_agents);
    let post = tokio::task::spawn_blocking(move || {
        let daemon = LiveDaemonOps {
            home: home_cloned.clone(),
            handle,
        };
        KeepAgentsUpdater::new(&home_cloned, &daemon, &SystemctlClient).apply(
            &staged,
            requested_channel,
            detached_already,
        )
    })
    .await??;
    println!(
        "Updated CCCC to {} with agents preserved (daemon pid={}).",
        post.version, post.pid
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::systemd::SystemdJob;
    use super::*;
    use cccc_core::update_capabilities::{KeepRefusal, UpdateCapabilities};
    use cccc_core::update_hold::read_recovery_hold;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    fn test_updater<'a>(
        home: &'a HomeLayout,
        daemon: &'a dyn DaemonOps,
        systemd: &'a dyn SystemdControl,
    ) -> KeepAgentsUpdater<'a> {
        KeepAgentsUpdater {
            home,
            daemon,
            systemd,
            probe_backoffs_ms: &[0, 0, 0, 0],
            ready_timeout: Duration::from_millis(30),
            poll_interval: Duration::from_millis(2),
        }
    }

    fn fake_daemon(
        exe: PathBuf,
        sha: String,
        probes: Vec<Result<IdentityProbeReply>>,
    ) -> FakeDaemon {
        FakeDaemon {
            probes: Mutex::new(VecDeque::from(probes)),
            exe_path: exe,
            live_sha: Mutex::new(sha),
            stop_result: Mutex::new(Some(StopOutcome::Stopped)),
            on_stop: None,
        }
    }

    fn ok_reply(pid: u32, version: &str) -> Result<IdentityProbeReply> {
        Ok(IdentityProbeReply {
            running: true,
            pid: Some(pid),
            version: Some(version.to_owned()),
        })
    }

    fn unavailable_reply() -> Result<IdentityProbeReply> {
        Ok(IdentityProbeReply {
            running: false,
            pid: None,
            version: None,
        })
    }

    fn staged_release(version: &str, bytes: &[u8]) -> StagedRelease {
        StagedRelease {
            version: version.to_owned(),
            binary_bytes: bytes.to_vec(),
            binary_sha256: sha256_hex(bytes),
            candidate: UpdateCandidate {
                build: BuildIdentity {
                    version: version.to_owned(),
                    source_id: "a".repeat(64),
                },
                capabilities: UpdateCapabilities {
                    local_restart: true,
                    preserve_agents: true,
                    intent_schemas: vec![2],
                    owner_contracts: vec![1],
                    mcp_registration_apis: vec![1],
                    mcp_daemon_contracts: vec![1],
                },
            },
        }
    }

    type StopHook = Box<dyn Fn(&FakeDaemon) + Send + Sync>;

    struct FakeDaemon {
        probes: Mutex<VecDeque<Result<IdentityProbeReply>>>,
        exe_path: PathBuf,
        live_sha: Mutex<String>,
        stop_result: Mutex<Option<StopOutcome>>,
        on_stop: Option<StopHook>,
    }

    impl DaemonOps for FakeDaemon {
        fn probe_identity(&self) -> Result<IdentityProbeReply> {
            let mut q = self.probes.lock().expect("lock");
            if q.len() > 1 {
                q.pop_front().expect("front")
            } else {
                match q.front() {
                    Some(Ok(v)) => Ok(v.clone()),
                    Some(Err(e)) => bail!("{e}"),
                    None => bail!("no probe queued"),
                }
            }
        }
        fn resolve_exe_and_hash(&self, _pid: u32) -> Result<(PathBuf, String)> {
            Ok((
                self.exe_path.clone(),
                self.live_sha.lock().expect("lock").clone(),
            ))
        }
        fn list_running_agents(&self) -> Result<Vec<String>> {
            Ok(vec!["g1:agent1".to_owned()])
        }
        fn request_preserving_shutdown(&self, _: u32, _: &str, _: &UpdateCandidate) -> StopOutcome {
            if let Some(cb) = &self.on_stop {
                cb(self);
            }
            self.stop_result
                .lock()
                .expect("lock")
                .take()
                .unwrap_or(StopOutcome::Stopped)
        }
        fn start_daemon(&self, _: &Path) -> Result<()> {
            Ok(())
        }
    }

    struct FakeSystemd {
        caller_inside: bool,
        unit_info: Mutex<SystemdUnitInfo>,
        jobs: Mutex<Vec<SystemdJob>>,
        cancelled: Mutex<Vec<String>>,
        detached: Mutex<Vec<DetachedUnitSpec>>,
        detach_error: Option<String>,
        starts: Mutex<usize>,
    }

    impl FakeSystemd {
        fn restart_always(main_pid: u32) -> Self {
            let info = SystemdUnitInfo {
                unit: "cccc.service".into(),
                active_state: "active".into(),
                main_pid,
                restart_policy: "always".into(),
                // Restart policy is orthogonal to KillMode; the apply()
                // refusal for control-group has its own tests below.
                kill_mode: "process".into(),
                control_group: "/system.slice/cccc.service".into(),
                user: "cccc".into(),
                ..Default::default()
            };
            Self {
                caller_inside: false,
                unit_info: Mutex::new(info),
                jobs: Mutex::new(Vec::new()),
                cancelled: Mutex::new(Vec::new()),
                detached: Mutex::new(Vec::new()),
                detach_error: None,
                starts: Mutex::new(0),
            }
        }
    }

    impl SystemdControl for FakeSystemd {
        fn detect_unit(&self, _: u32) -> Option<String> {
            Some("cccc.service".to_owned())
        }
        fn inspect_unit(&self, _: &str) -> Result<SystemdUnitInfo> {
            Ok(self.unit_info.lock().expect("lock").clone())
        }
        fn caller_in_unit(&self, _: &str) -> bool {
            self.caller_inside
        }
        fn list_jobs(&self) -> Result<Vec<SystemdJob>> {
            Ok(self.jobs.lock().expect("lock").clone())
        }
        fn cancel_job(&self, id: &str) -> Result<()> {
            self.cancelled.lock().expect("lock").push(id.to_owned());
            Ok(())
        }
        fn start_unit(&self, _: &str) -> Result<()> {
            *self.starts.lock().expect("lock") += 1;
            Ok(())
        }
        fn run_detached_unit(&self, spec: &DetachedUnitSpec) -> Result<()> {
            self.detached.lock().expect("lock").push(spec.clone());
            if let Some(err) = &self.detach_error {
                return Err(anyhow::anyhow!("{err}"));
            }
            Ok(())
        }
    }

    #[test]
    fn identity_probe_retries_transient_unavailable_and_rejects_pid_mismatch_immediately() {
        let mut replies = VecDeque::from([
            unavailable_reply(),
            Ok(IdentityProbeReply {
                running: false,
                pid: Some(42),
                version: Some("0.4.82".into()),
            }),
            Err(anyhow::anyhow!("transient timeout")),
            ok_reply(42, "0.4.82"),
        ]);
        let id = probe_identity_with_retry(Some(42), &[0, 0, 0, 0, 0, 0], || {
            replies.pop_front().expect("reply")
        })
        .expect("succeeds after transient unavailable replies");
        assert_eq!((id.pid, id.version.as_str()), (42, "0.4.82"));

        let mut calls = 0;
        let err = probe_identity_with_retry(Some(42), &[0, 0, 0, 0], || {
            calls += 1;
            ok_reply(99, "0.4.82")
        })
        .expect_err("non-null different pid fails immediately");
        assert_eq!(calls, 1);
        assert_eq!(
            err,
            ProbeError::PidMismatch {
                expected: 42,
                observed: 99
            }
        );
    }

    #[test]
    fn caller_inside_daemon_unit_hands_off_to_transient_unit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let daemon = fake_daemon(
            exe,
            sha256_hex(b"old-binary"),
            vec![ok_reply(100, "0.4.82"), ok_reply(200, "0.4.83")],
        );
        let mut systemd = FakeSystemd::restart_always(100);
        systemd.caller_inside = true;
        let post = test_updater(&home, &daemon, &systemd)
            .apply(
                &staged_release("0.4.83", b"new-binary"),
                Some(ReleaseChannelArg::Stable),
                false,
            )
            .expect("handoff succeeds");
        assert_eq!(post.pid, 200);
        let specs = systemd.detached.lock().expect("lock");
        assert_eq!(specs.len(), 1);
        assert!(specs[0].argv.contains(&"--detached-keep-agents".to_owned()));
    }

    #[test]
    fn detached_unit_denied_stops_before_write_or_stop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let daemon = fake_daemon(
            exe.clone(),
            sha256_hex(b"old-binary"),
            vec![ok_reply(100, "0.4.82")],
        );
        let mut systemd = FakeSystemd::restart_always(100);
        systemd.caller_inside = true;
        systemd.detach_error = Some(
            "`systemd-run --system --wait --collect --quiet --unit=cccc-update-detached \
             -- /path/cccc update --keep-agents --detached-keep-agents` failed \
             (status exit status: 1): Failed to start transient service unit: \
             Interactive authentication required."
                .to_owned(),
        );
        let err = test_updater(&home, &daemon, &systemd)
            .apply(
                &staged_release("0.4.83", b"new-binary"),
                Some(ReleaseChannelArg::Stable),
                false,
            )
            .expect_err("polkit-denied detach must fail the apply");
        let message = format!("{err:#}");
        assert!(message.contains("outside the service"), "{message}");
        assert!(message.contains("cccc.service"), "{message}");
        assert_eq!(*systemd.detached.lock().expect("lock").len(), 1);
        assert_eq!(std::fs::read(&exe).expect("read"), b"old-binary");
        assert!(
            daemon.stop_result.lock().expect("lock").is_some(),
            "no shutdown may be requested"
        );
        assert!(read_recovery_hold(&home).expect("hold").is_none());
    }

    fn kill_mode_systemd(kill_mode: &str, caller_inside: bool) -> FakeSystemd {
        let mut systemd = FakeSystemd::restart_always(100);
        systemd.unit_info.lock().expect("lock").kill_mode = kill_mode.to_owned();
        systemd.caller_inside = caller_inside;
        systemd
    }

    #[test]
    fn control_group_kill_mode_refuses_before_write_or_stop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let daemon = fake_daemon(
            exe.clone(),
            sha256_hex(b"old-binary"),
            vec![ok_reply(100, "0.4.82")],
        );
        // Caller outside the unit.
        let systemd = kill_mode_systemd("control-group", false);
        let err = test_updater(&home, &daemon, &systemd)
            .apply(&staged_release("0.4.83", b"new-binary"), None, false)
            .expect_err("control-group must refuse");
        let message = format!("{err:#}");
        assert!(message.contains("KillMode=process"), "{message}");
        assert!(message.contains("daemon-reload"), "{message}");
        // Mixed case: caller inside the unit must refuse too, not detach.
        let mixed_systemd = kill_mode_systemd("control-group", true);
        let err = test_updater(&home, &daemon, &mixed_systemd)
            .apply(&staged_release("0.4.83", b"new-binary"), None, false)
            .expect_err("control-group with caller inside must refuse");
        assert!(format!("{err:#}").contains("KillMode=process"), "{err:#}");
        assert!(mixed_systemd.detached.lock().expect("lock").is_empty());
        assert!(systemd.detached.lock().expect("lock").is_empty());
        assert_eq!(std::fs::read(&exe).expect("read"), b"old-binary");
        assert!(
            daemon.stop_result.lock().expect("lock").is_some(),
            "no shutdown may be requested"
        );
    }

    #[test]
    fn empty_kill_mode_refuses_as_unreadable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let daemon = fake_daemon(
            exe.clone(),
            sha256_hex(b"old-binary"),
            vec![ok_reply(100, "0.4.82")],
        );
        let systemd = kill_mode_systemd("", false);
        let err = test_updater(&home, &daemon, &systemd)
            .apply(&staged_release("0.4.83", b"new-binary"), None, false)
            .expect_err("empty KillMode must refuse");
        let message = format!("{err:#}");
        assert!(message.contains("unreadable"), "{message}");
        assert!(message.contains("KillMode=process"), "{message}");
        assert!(systemd.detached.lock().expect("lock").is_empty());
        assert_eq!(std::fs::read(&exe).expect("read"), b"old-binary");
    }

    #[test]
    fn restart_always_swaps_before_stop_retries_post_swap_probe_and_verifies_identity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let systemd = Arc::new(FakeSystemd::restart_always(100));
        systemd.jobs.lock().expect("lock").push(SystemdJob {
            id: "77".into(),
            unit: "cccc.service".into(),
            job_type: "restart".into(),
            state: "waiting".into(),
        });
        let release = staged_release("0.4.83", b"new-binary");
        let (exe_check, sd_cb, new_sha) =
            (exe.clone(), systemd.clone(), release.binary_sha256.clone());
        let mut daemon = fake_daemon(
            exe,
            sha256_hex(b"old-binary"),
            vec![
                ok_reply(100, "0.4.82"),
                ok_reply(100, "0.4.82"),
                unavailable_reply(),
                ok_reply(201, "0.4.83"),
            ],
        );
        daemon.on_stop = Some(Box::new(move |d| {
            assert_eq!(std::fs::read(&exe_check).expect("read"), b"new-binary");
            *d.live_sha.lock().expect("lock") = new_sha.clone();
            let mut info = sd_cb.unit_info.lock().expect("lock");
            info.main_pid = 201;
            info.n_restarts = 1;
        }));
        let post = KeepAgentsUpdater::new(&home, &daemon, systemd.as_ref())
            .with_test_timings(
                &[0, 0, 0, 0],
                Duration::from_millis(50),
                Duration::from_millis(1),
            )
            .apply(&release, None, true)
            .expect("restart_always update succeeds");
        assert_eq!(post.pid, 201);
        assert_eq!(*systemd.cancelled.lock().expect("lock"), vec!["77"]);
        assert_eq!(*systemd.starts.lock().expect("lock"), 0);
    }

    #[test]
    fn keep_refusal_restores_binary_and_refuses_non_interactively() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let daemon = fake_daemon(
            exe.clone(),
            sha256_hex(b"old-binary"),
            vec![ok_reply(100, "0.4.82"), ok_reply(100, "0.4.82")],
        );
        *daemon.stop_result.lock().expect("lock") = Some(StopOutcome::Refused(KeepDecision {
            allowed: false,
            refusals: vec![KeepRefusal {
                code: "mcp_not_observed".into(),
                group_id: None,
                actor_id: None,
                owner_id: None,
                display_name: None,
                message: "candidate lacks required MCP contract".into(),
            }],
        }));
        let err = KeepAgentsUpdater::new(&home, &daemon, &FakeSystemd::restart_always(100))
            .with_test_timings(&[0, 0], Duration::from_millis(50), Duration::from_millis(1))
            .apply(&staged_release("0.4.83", b"new-binary"), None, true)
            .expect_err("must refuse non-interactively");
        assert!(err.to_string().contains("mcp_not_observed"));
        assert_eq!(std::fs::read(&exe).expect("read"), b"old-binary");
        assert!(read_recovery_hold(&home).expect("hold").is_none());
    }

    #[test]
    fn post_swap_main_pid_mismatch_and_stale_recovery_writes_recovery_hold() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        let exe = dir.path().join("cccc");
        std::fs::write(&exe, b"old-binary").expect("write");
        let daemon = fake_daemon(
            exe.clone(),
            sha256_hex(b"old-binary"),
            vec![
                ok_reply(100, "0.4.82"),
                ok_reply(100, "0.4.82"),
                ok_reply(201, "0.4.83"),
                ok_reply(100, "0.4.82"),
            ],
        );
        let err = KeepAgentsUpdater::new(&home, &daemon, &FakeSystemd::restart_always(999))
            .with_test_timings(&[0, 0], Duration::from_millis(20), Duration::from_millis(2))
            .apply(&staged_release("0.4.83", b"new-binary"), None, true)
            .expect_err("must fail and write recovery hold");
        assert!(err.to_string().contains("recovery hold written"));
        assert!(read_recovery_hold(&home).expect("hold").is_some());
        assert_eq!(std::fs::read(&exe).expect("read"), b"old-binary");
    }
}
