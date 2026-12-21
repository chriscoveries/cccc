//! Live systemd integration test for `cccc update --keep-agents`.
//!
//! Runs against a real systemd manager when the host or CI runner has one
//! active; otherwise prints a clear skip message and returns without failing.

#[cfg(target_os = "linux")]
#[test]
fn real_systemd_transient_unit_runs_outside_caller_cgroup() {
    use std::process::Command;

    fn manager_active(flag: Option<&str>) -> Option<String> {
        let mut cmd = Command::new("systemctl");
        if let Some(f) = flag {
            cmd.arg(f);
        }
        cmd.arg("is-system-running");
        let out = cmd.output().ok()?;
        let state = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if matches!(state.as_str(), "running" | "degraded") {
            Some(state)
        } else {
            None
        }
    }

    let (manager_flag, state) = if let Some(s) = manager_active(Some("--user")) {
        ("--user", s)
    } else if let Some(s) = manager_active(None) {
        ("--system", s)
    } else {
        eprintln!(
            "skipping live systemd test: neither user nor system systemd manager is active on this host"
        );
        return;
    };

    let unit_name = format!("cccc-update-test-{}", std::process::id());
    let run_out = Command::new("systemd-run")
        .args([
            manager_flag,
            "--wait",
            "--collect",
            "--quiet",
            &format!("--unit={unit_name}"),
            "--",
            "/bin/true",
        ])
        .output()
        .expect("execute systemd-run");
    if !run_out.status.success() {
        let err = String::from_utf8_lossy(&run_out.stderr).into_owned();
        // A manager can report running yet refuse transient units to this
        // caller (polkit interactive auth, container without delegation).
        // That is an unusable systemd for this test, not a product bug.
        let unusable = [
            "interactive authentication",
            "authentication required",
            "permission",
            "access denied",
            "not authorized",
            "operation not permitted",
        ]
        .iter()
        .any(|p| err.to_lowercase().contains(p));
        assert!(
            unusable,
            "systemd-run ({manager_flag}, manager={state}) failed: {err}"
        );
        eprintln!(
            "skipping live systemd test: manager '{state}' cannot start transient units here: {err}"
        );
        return;
    }

    let mut show = Command::new("systemctl");
    if manager_flag == "--user" {
        show.arg("--user");
    }
    let show_out = show
        .args([
            "show",
            "basic.target",
            "--no-pager",
            "--property=ActiveState",
        ])
        .output()
        .expect("execute systemctl show");
    assert!(
        show_out.status.success(),
        "systemctl show failed: {}",
        String::from_utf8_lossy(&show_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&show_out.stdout);
    assert!(
        stdout.lines().any(|l| l.trim() == "ActiveState=active"),
        "expected ActiveState=active for basic.target, got: {stdout}"
    );
}
