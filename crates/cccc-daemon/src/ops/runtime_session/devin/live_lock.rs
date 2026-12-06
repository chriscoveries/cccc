//! Linux evidence that a session belongs to the managed process tree.
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const MAX_PROCESSES: usize = 64;
const MAX_THREADS: usize = 128;
const MAX_DESCRIPTORS: usize = 512;

fn process_identity(pid: u32) -> Option<(u32, u64)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, stat_fields) = stat.rsplit_once(')')?;
    let parent = stat_fields.split_whitespace().nth(1)?.parse().ok()?;
    let started = stat_fields.split_whitespace().nth(19)?.parse().ok()?;
    Some((parent, started))
}

fn children(process: &Path) -> Vec<u32> {
    let Ok(threads) = process.join("task").read_dir() else {
        return Vec::new();
    };
    threads
        .take(MAX_THREADS)
        .filter_map(Result::ok)
        .filter_map(|thread| fs::read_to_string(thread.path().join("children")).ok())
        .flat_map(|ids| {
            ids.split_whitespace()
                .filter_map(|id| id.parse().ok())
                .take(MAX_PROCESSES)
                .collect::<Vec<_>>()
        })
        .take(MAX_PROCESSES)
        .collect()
}

fn held_sessions(process: &Path, candidates: &[String]) -> BTreeSet<String> {
    let Ok(descriptors) = process.join("fd").read_dir() else {
        return BTreeSet::new();
    };
    let targets: BTreeSet<PathBuf> = descriptors
        .take(MAX_DESCRIPTORS)
        .filter_map(Result::ok)
        .filter_map(|fd| fd.path().read_link().ok())
        .filter(|target| target.is_absolute())
        .collect();
    targets
        .iter()
        .filter_map(|target| {
            let id = target.file_name()?.to_str()?.strip_suffix(".lock")?;
            let locks = target.parent()?;
            let cli = locks.parent()?;
            if !locks.ends_with("session_locks")
                || !cli.ends_with("cli")
                || !targets.contains(&cli.join("sessions.db"))
                || !candidates.iter().any(|candidate| candidate == id)
            {
                return None;
            }
            Some(id.to_owned())
        })
        .collect()
}

pub(super) fn attributed_session(leader: u32, candidates: &[String]) -> Option<String> {
    let original = process_identity(leader)?;
    let mut pending = vec![(leader, original.0)];
    let mut seen = BTreeSet::new();
    let mut sessions = BTreeSet::new();
    while let Some((pid, parent)) = pending.pop() {
        if !seen.insert(pid) {
            continue;
        }
        if seen.len() > MAX_PROCESSES {
            return None;
        }
        let Some(identity) = process_identity(pid) else {
            continue;
        };
        if identity.0 != parent {
            continue;
        }
        let path = PathBuf::from(format!("/proc/{pid}"));
        let held = held_sessions(&path, candidates);
        let descendants = children(&path);
        if process_identity(pid) == Some(identity) {
            sessions.extend(held);
            pending.extend(descendants.into_iter().map(|child| (child, pid)));
        }
    }
    if process_identity(leader) == Some(original) && sessions.len() == 1 {
        sessions.pop_first()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_a_foreign_list_candidate_without_an_owned_lock() {
        let temp = tempfile::tempdir().expect("store");
        let cli = temp.path().join("cli");
        let locks = cli.join("session_locks");
        fs::create_dir_all(&locks).expect("lock directory");
        let _database = fs::File::create(cli.join("sessions.db")).expect("database");
        let pid = std::process::id();
        let candidates = ["foreign-session".to_owned(), "actor-session".to_owned()];
        assert_eq!(attributed_session(pid, &candidates[..1]), None);
        let _lock = fs::File::create(locks.join("actor-session.lock")).expect("session lock");
        assert_eq!(
            attributed_session(pid, &candidates).as_deref(),
            Some("actor-session")
        );
        let _other = fs::File::create(locks.join("foreign-session.lock")).expect("second lock");
        assert_eq!(attributed_session(pid, &candidates), None);
    }
}
