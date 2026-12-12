//! Read-only discovery for a system service installed with its own CCCC_HOME.
//! Keep service discovery local to doctor. Other commands use the caller's home.
use cccc_core::HomeLayout;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

pub(super) async fn fallback(home: &HomeLayout) -> Option<HomeLayout> {
    let explicit = cccc_core::home::context_var_os("CCCC_HOME");
    if !should_probe(explicit.as_deref(), &cccc_client::address_path(home)) {
        return None;
    }
    let mut command = cccc_runtime::background_tokio_command("systemctl");
    command
        .args([
            "show",
            "--no-pager",
            "--property=ActiveState",
            "--property=Environment",
            "cccc.service",
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_millis(750), command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    // Never log or include the unit environment in the report.
    let path = active_home(std::str::from_utf8(&output.stdout).ok()?)?;
    let service = HomeLayout::from_path(path).ok()?;
    (service != *home).then_some(service)
}

fn should_probe(explicit: Option<&std::ffi::OsStr>, address: &Path) -> bool {
    explicit.is_none_or(std::ffi::OsStr::is_empty) && matches!(address.try_exists(), Ok(false))
}

fn active_home(properties: &str) -> Option<PathBuf> {
    if !properties.lines().any(|line| line == "ActiveState=active") {
        return None;
    }
    let environment = properties
        .lines()
        .find_map(|line| line.strip_prefix("Environment="))?;
    let assignments = shell_words::split(environment).ok()?;
    let path = assignments
        .iter()
        .rev()
        .find_map(|item| item.strip_prefix("CCCC_HOME="))?;
    Path::new(path).is_absolute().then(|| PathBuf::from(path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_default_address_allows_service_discovery() {
        let temp = tempfile::tempdir().expect("tempdir");
        let address = temp.path().join("address");
        assert!(should_probe(None, &address));
        assert!(should_probe(Some("".as_ref()), &address));
        assert!(!should_probe(Some("custom".as_ref()), &address));
        std::fs::write(&address, "{}").expect("existing address");
        assert!(!should_probe(None, &address));
    }

    #[test]
    fn selects_only_an_active_units_absolute_home() {
        assert_eq!(
            active_home(
                "Environment=OTHER=1 \"CCCC_HOME=/opt/service data\" LANG=C\nActiveState=active\n"
            ),
            Some(PathBuf::from("/opt/service data"))
        );
        for properties in [
            "ActiveState=inactive\nEnvironment=CCCC_HOME=/opt/data",
            "ActiveState=active\nEnvironment=OTHER_CCCC_HOME=/opt/data",
            "ActiveState=active\nEnvironment=CCCC_HOME=relative",
            "ActiveState=active\nEnvironment=CCCC_HOME=/opt/data CCCC_HOME=",
            "ActiveState=active\nEnvironment=\"OTHER=1 CCCC_HOME=/opt/data\"",
            "ActiveState=active\nEnvironment=\"CCCC_HOME=/opt/data",
        ] {
            assert_eq!(active_home(properties), None);
        }
    }
}
