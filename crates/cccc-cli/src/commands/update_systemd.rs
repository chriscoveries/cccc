//! Systemd inspection, transient unit handoff, and queued-job cancellation for
//! `cccc update --keep-agents`.
//!
//! Intentionally exposes no `stop_unit` operation: preserved agents may live in
//! the daemon's service cgroup, where `systemctl stop` under
//! `KillMode=control-group` would terminate them.

use std::fs;
use std::time::Duration;

use anyhow::{Context, Result, bail};

const SYSTEMCTL_TIMEOUT: Duration = Duration::from_secs(15);
const DETACHED_UNIT_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const SYSTEMCTL_OUTPUT_LIMIT: usize = 256 * 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SystemdUnitInfo {
    pub unit: String,
    pub active_state: String,
    pub main_pid: u32,
    pub n_restarts: u32,
    pub restart_policy: String,
    pub kill_mode: String,
    pub control_group: String,
    pub user: String,
}

impl SystemdUnitInfo {
    #[must_use]
    pub(crate) fn is_restart_always(&self) -> bool {
        self.restart_policy == "always"
    }

    #[must_use]
    pub(crate) fn is_control_group_kill_mode(&self) -> bool {
        self.kill_mode.is_empty() || self.kill_mode == "control-group"
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SystemdJob {
    pub id: String,
    pub unit: String,
    pub job_type: String,
    pub state: String,
}

/// Specification for a transient systemd unit that runs `cccc update --keep-agents`
/// outside the daemon's own cgroup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DetachedUnitSpec {
    pub name: String,
    pub user_manager: bool,
    pub run_as_user: Option<String>,
    pub env: Vec<(String, String)>,
    pub argv: Vec<String>,
}

pub(crate) trait SystemdControl: Send + Sync {
    fn detect_unit(&self, daemon_pid: u32) -> Option<String>;
    fn inspect_unit(&self, unit: &str) -> Result<SystemdUnitInfo>;
    fn caller_in_unit(&self, unit: &str) -> bool;
    fn list_jobs(&self) -> Result<Vec<SystemdJob>>;
    fn cancel_job(&self, job_id: &str) -> Result<()>;
    fn start_unit(&self, unit: &str) -> Result<()>;
    fn run_detached_unit(&self, spec: &DetachedUnitSpec) -> Result<()>;
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct SystemctlClient;

fn run_cmd(program: &str, args: &[&str], timeout: Duration) -> Result<String> {
    let mut command = cccc_runtime::background_command(program);
    command.args(args);
    let output =
        cccc_runtime::capture_command_blocking(&mut command, None, timeout, SYSTEMCTL_OUTPUT_LIMIT)
            .with_context(|| format!("failed to execute `{program} {}`", args.join(" ")))?;
    if !output.status.success() {
        bail!(
            "`{program} {}` failed (status {}): {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

impl SystemdControl for SystemctlClient {
    fn detect_unit(&self, daemon_pid: u32) -> Option<String> {
        let content = fs::read_to_string(format!("/proc/{daemon_pid}/cgroup")).ok()?;
        parse_service_unit_from_cgroup(&content)
    }

    fn inspect_unit(&self, unit: &str) -> Result<SystemdUnitInfo> {
        let stdout = run_cmd(
            "systemctl",
            &[
                "show",
                unit,
                "--no-pager",
                "--property=ActiveState,MainPID,NRestarts,Restart,KillMode,ControlGroup,User",
            ],
            SYSTEMCTL_TIMEOUT,
        )?;
        Ok(parse_unit_properties(unit, &stdout))
    }

    fn caller_in_unit(&self, unit: &str) -> bool {
        let Ok(content) = fs::read_to_string("/proc/self/cgroup") else {
            return false;
        };
        cgroup_contains_unit(&content, unit)
    }

    fn list_jobs(&self) -> Result<Vec<SystemdJob>> {
        let stdout = run_cmd(
            "systemctl",
            &["list-jobs", "--no-legend", "--plain"],
            SYSTEMCTL_TIMEOUT,
        )?;
        Ok(parse_list_jobs(&stdout))
    }

    fn cancel_job(&self, job_id: &str) -> Result<()> {
        let _ = run_cmd("systemctl", &["cancel", job_id], SYSTEMCTL_TIMEOUT)?;
        Ok(())
    }

    fn start_unit(&self, unit: &str) -> Result<()> {
        let _ = run_cmd("systemctl", &["start", unit], SYSTEMCTL_TIMEOUT)?;
        Ok(())
    }

    fn run_detached_unit(&self, spec: &DetachedUnitSpec) -> Result<()> {
        let manager = if spec.user_manager {
            "--user"
        } else {
            "--system"
        };
        let mut args: Vec<String> = vec![
            manager.to_owned(),
            "--wait".to_owned(),
            "--collect".to_owned(),
            "--quiet".to_owned(),
            format!("--unit={}", spec.name),
            "--property=RuntimeMaxSec=20min".to_owned(),
        ];
        if let Some(user) = &spec.run_as_user {
            args.push(format!("--property=User={user}"));
        }
        for (key, value) in &spec.env {
            args.push(format!("--setenv={key}={value}"));
        }
        args.push("--".to_owned());
        args.extend(spec.argv.iter().cloned());
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let _ = run_cmd("systemd-run", &arg_refs, DETACHED_UNIT_TIMEOUT)?;
        Ok(())
    }
}

/// Cancels queued (`waiting`) stop/restart-family jobs targeting `unit`.
/// Jobs already `running` are left alone.
pub(crate) fn cancel_queued_stop_or_restart_jobs(
    systemd: &dyn SystemdControl,
    unit: &str,
) -> Vec<String> {
    let Ok(jobs) = systemd.list_jobs() else {
        return Vec::new();
    };
    let mut cancelled = Vec::new();
    for job in jobs {
        if job.unit == unit
            && job.state != "running"
            && matches!(
                job.job_type.as_str(),
                "stop" | "restart" | "reload-or-restart" | "try-restart"
            )
            && systemd.cancel_job(&job.id).is_ok()
        {
            cancelled.push(job.id);
        }
    }
    cancelled
}

#[must_use]
pub(crate) fn parse_service_unit_from_cgroup(cgroup_content: &str) -> Option<String> {
    cgroup_content
        .lines()
        .filter_map(|line| line.rsplit(':').next())
        .flat_map(|path| path.split('/').rev())
        .find(|seg| seg.ends_with(".service"))
        .map(str::to_owned)
}

#[must_use]
pub(crate) fn cgroup_contains_unit(cgroup_content: &str, unit: &str) -> bool {
    !unit.is_empty()
        && cgroup_content
            .lines()
            .filter_map(|line| line.rsplit(':').next())
            .any(|path| path.split('/').any(|seg| seg == unit))
}

#[must_use]
pub(crate) fn parse_unit_properties(unit: &str, stdout: &str) -> SystemdUnitInfo {
    let mut info = SystemdUnitInfo {
        unit: unit.to_owned(),
        ..Default::default()
    };
    for line in stdout.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key.trim() {
            "ActiveState" => info.active_state = value.trim().to_owned(),
            "MainPID" => info.main_pid = value.trim().parse().unwrap_or(0),
            "NRestarts" => info.n_restarts = value.trim().parse().unwrap_or(0),
            "Restart" => info.restart_policy = value.trim().to_owned(),
            "KillMode" => info.kill_mode = value.trim().to_owned(),
            "ControlGroup" => info.control_group = value.trim().to_owned(),
            "User" => info.user = value.trim().to_owned(),
            _ => {}
        }
    }
    info
}

#[must_use]
pub(crate) fn parse_list_jobs(stdout: &str) -> Vec<SystemdJob> {
    let mut jobs = Vec::new();
    for line in stdout.lines() {
        let mut parts = line.split_whitespace();
        let (Some(id), Some(unit), Some(job_type), Some(state)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        jobs.push(SystemdJob {
            id: id.to_owned(),
            unit: unit.to_owned(),
            job_type: job_type.to_owned(),
            state: state.to_owned(),
        });
    }
    jobs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_service_unit_and_caller_membership_from_cgroup() {
        let cgroup = "0::/system.slice/cccc.service\n";
        assert_eq!(
            parse_service_unit_from_cgroup(cgroup).as_deref(),
            Some("cccc.service")
        );
        assert!(cgroup_contains_unit(cgroup, "cccc.service"));
        assert!(!cgroup_contains_unit(cgroup, "other.service"));

        let nested =
            "0::/user.slice/user-1000.slice/user\u{40}1000.service/app.slice/cccc.service/agent\n";
        assert_eq!(
            parse_service_unit_from_cgroup(nested).as_deref(),
            Some("cccc.service")
        );
        assert!(cgroup_contains_unit(nested, "cccc.service"));
    }

    #[test]
    fn parses_unit_properties_and_list_jobs() {
        let props = "\
ActiveState=active
MainPID=4242
NRestarts=1
Restart=always
KillMode=control-group
ControlGroup=/system.slice/cccc.service
User=cccc
";
        let info = parse_unit_properties("cccc.service", props);
        assert_eq!(info.active_state, "active");
        assert_eq!(info.main_pid, 4242);
        assert_eq!(info.n_restarts, 1);
        assert!(info.is_restart_always());
        assert!(info.is_control_group_kill_mode());
        assert_eq!(info.user, "cccc");

        let jobs_out = "\
101 cccc.service stop waiting
102 cccc.service restart running
103 other.service stop waiting
";
        let jobs = parse_list_jobs(jobs_out);
        assert_eq!(jobs.len(), 3);
        assert_eq!(jobs[0].id, "101");
        assert_eq!(jobs[1].state, "running");
        assert_eq!(jobs[2].unit, "other.service");
    }
}
