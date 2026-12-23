use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::process::Command;

use crate::Scope;

pub fn detect(path: &Path) -> io::Result<Scope> {
    detect_with_env(path, &[])
}

fn non_empty_regular(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .map(|meta| meta.is_file() && meta.len() > 0)
        .unwrap_or(false)
}

fn live_campaign_root(path: &Path) -> Option<PathBuf> {
    path.ancestors()
        .find(|dir| {
            if !non_empty_regular(&dir.join(".seat-campaign")) {
                return false;
            }
            let Some(name) = dir.file_name().and_then(|n| n.to_str()) else {
                return false;
            };
            let Some(parent) = dir.parent() else {
                return false;
            };
            non_empty_regular(&parent.join(format!(".{name}.seat")).join("chain"))
        })
        .map(Path::to_path_buf)
}

fn detect_with_env(path: &Path, env: &[(&str, &OsStr)]) -> io::Result<Scope> {
    let absolute = path.canonicalize()?;
    // A live campaign inside another repository must key on the campaign, not
    // the enclosing Git toplevel, so the campaign check runs before rev-parse.
    let root = live_campaign_root(&absolute)
        .or_else(|| {
            git_output(&absolute, &["rev-parse", "--show-toplevel"], env).map(PathBuf::from)
        })
        .unwrap_or_else(|| absolute.clone());
    // Scope keys also address persisted defaults and ledger history. Preserve
    // the established Git URL resolution when deriving their identity.
    let remote = git_output(&root, &["remote", "get-url", "origin"], env)
        .map(|value| normalize_remote(&value))
        .unwrap_or_default();
    let url = root.to_string_lossy().into_owned();
    let seed = if remote.is_empty() { &url } else { &remote };
    let digest = Sha256::digest(seed.as_bytes());
    Ok(Scope {
        scope_key: format!("s_{digest:x}")[..14].to_owned(),
        url,
        label: root
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("scope")
            .into(),
        git_remote: remote,
    })
}

pub fn normalize_remote(value: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        return String::new();
    }
    if let Some((user_host, path)) = value.split_once(':')
        && let Some((user, host)) = user_host.split_once('@')
        && !user.is_empty()
        && !host.is_empty()
        && !host.contains('/')
        && !path.is_empty()
    {
        return format!(
            "https://{host}/{}",
            path.strip_suffix(".git").unwrap_or(path)
        );
    }
    if let Some(value) = value.strip_prefix("ssh://") {
        let value = value.replacen("git@", "", 1);
        if let Some((host, path)) = value.split_once('/') {
            return format!(
                "https://{host}/{}",
                path.strip_suffix(".git").unwrap_or(path)
            );
        }
    }
    if value.starts_with("http://") || value.starts_with("https://") {
        return value.strip_suffix(".git").unwrap_or(value).to_owned();
    }
    value.to_owned()
}

fn git_output(cwd: &Path, args: &[&str], env: &[(&str, &OsStr)]) -> Option<String> {
    let output = cccc_runtime::background_command("git")
        .args(args)
        .current_dir(cwd)
        .envs(env.iter().copied())
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_normalization_matches_python_identity_contract() {
        for (input, expected) in [
            (
                concat!("git@", "github.com", ":Acme/Repo.git"),
                "https://github.com/Acme/Repo",
            ),
            (
                concat!("ssh://git@", "github.com/Acme/Repo.git"),
                "https://github.com/Acme/Repo",
            ),
            (
                "https://github.com/Acme/Repo.git",
                "https://github.com/Acme/Repo",
            ),
            ("file:///tmp/Repo.git", "file:///tmp/Repo.git"),
        ] {
            assert_eq!(normalize_remote(input), expected);
        }
    }

    #[test]
    fn detected_scope_returns_the_normalized_remote_and_python_compatible_key() {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = temp.path().join("home");
        std::fs::create_dir(&home).expect("home");
        // A hostile HOME config must not leak into the fixture repo.
        let hostile = concat!(
            "[url \"https://example.invalid/\"]\n\tinsteadOf = git@",
            "github.com:\n"
        );
        std::fs::write(home.join(".gitconfig"), hostile).expect("hostile gitconfig");
        let global = temp.path().join("gitconfig");
        std::fs::write(&global, "").expect("gitconfig");
        let config_home = home.join(".config");
        let null = if cfg!(windows) { "NUL" } else { "/dev/null" };
        let env = [
            ("GIT_CONFIG_GLOBAL", global.as_os_str()),
            ("GIT_CONFIG_SYSTEM", OsStr::new(null)),
            ("GIT_CONFIG_COUNT", OsStr::new("0")),
            ("HOME", home.as_os_str()),
            ("XDG_CONFIG_HOME", config_home.as_os_str()),
        ];
        let git = |args: &[&str]| {
            let status = Command::new("git")
                .args(args)
                .current_dir(temp.path())
                .envs(env.iter().copied())
                .status()
                .expect("git");
            assert!(status.success(), "git {args:?}");
        };
        git(&["init", "--quiet"]);
        let origin = ["git@", "github.com", ":Acme/Repo.git"].concat();
        git(&["remote", "add", "origin", &origin]);

        let scope = detect_with_env(temp.path(), &env).expect("scope");

        assert_eq!(scope.git_remote, "https://github.com/Acme/Repo");
        assert_eq!(scope.scope_key, "s_3b1f782ba15e");
    }

    #[test]
    fn detected_scope_pins_live_campaign_root_from_subdirectory() {
        let temp = tempfile::tempdir().expect("tempdir");
        let camp = temp.path().join("demo");
        let sub = camp.join("drafts").join("nested");
        let store = temp.path().join(".demo.seat");
        std::fs::create_dir_all(&sub).expect("sub");
        std::fs::create_dir_all(&store).expect("store");
        std::fs::write(camp.join(".seat-campaign"), "0123456789abcdef\n").expect("marker");
        std::fs::write(store.join("chain"), "seal-1\n").expect("chain");

        let root_scope = detect_with_env(&camp, &[]).expect("root scope");
        let sub_scope = detect_with_env(&sub, &[]).expect("sub scope");

        assert_eq!(sub_scope.scope_key, root_scope.scope_key);
        assert_eq!(sub_scope.url, root_scope.url);
        assert_eq!(sub_scope.label, "demo");
    }

    #[test]
    fn live_campaign_inside_a_repository_keys_on_the_campaign() {
        let temp = tempfile::tempdir().expect("tempdir");
        let repo = temp.path();
        let camp = repo.join("demo");
        let sub = camp.join("drafts");
        let store = temp.path().join(".demo.seat");
        std::fs::create_dir_all(&sub).expect("sub");
        std::fs::create_dir_all(&store).expect("store");
        std::fs::write(camp.join(".seat-campaign"), "0123456789abcdef\n").expect("marker");
        std::fs::write(store.join("chain"), "seal-1\n").expect("chain");
        let status = Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(repo)
            .status()
            .expect("git init");
        assert!(status.success());

        let repo_scope = detect_with_env(repo, &[]).expect("repo scope");
        let camp_scope = detect_with_env(&sub, &[]).expect("campaign scope");

        assert_ne!(camp_scope.scope_key, repo_scope.scope_key);
        assert_eq!(camp_scope.url, camp.to_string_lossy().into_owned());
        assert_eq!(camp_scope.label, "demo");
    }
}
