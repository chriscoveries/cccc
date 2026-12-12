use serde_json::{Map, Value};
use std::io;

use super::apply::{apply_all, count_finished_tasks};
use super::migration::migrate_legacy_json;
use super::model::{ContextDoc, ContextSyncResult, SyncMode};
use super::yaml_storage::{self, ContextPaths};
use crate::fs::with_exclusive_lock;
use crate::{GroupStore, HomeLayout};

#[derive(Debug, Clone)]
pub struct ContextStore {
    home: HomeLayout,
}

impl ContextStore {
    pub fn new(home: HomeLayout) -> io::Result<Self> {
        home.initialize().map_err(io::Error::other)?;
        Ok(Self { home })
    }

    pub fn load(&self, group_id: &str) -> io::Result<ContextDoc> {
        let paths = self.paths(group_id)?;
        with_exclusive_lock(&paths.lock_file, || {
            migrate_legacy_json(&paths)?;
            yaml_storage::load(&paths)
        })
    }

    pub fn load_overview(&self, group_id: &str) -> io::Result<ContextDoc> {
        let paths = self.paths(group_id)?;
        with_exclusive_lock(&paths.lock_file, || {
            migrate_legacy_json(&paths)?;
            yaml_storage::load_overview(&paths)
        })
    }

    pub fn version(&self, document: &ContextDoc) -> io::Result<String> {
        Ok(format!("ctxv:{}", document.revision))
    }

    pub fn tasks_version(&self, document: &ContextDoc) -> String {
        format!("tasksv:{}", document.tasks_revision)
    }

    pub fn sync(
        &self,
        group_id: &str,
        operations: &[Map<String, Value>],
        if_version: Option<&str>,
        by: &str,
        dry_run: bool,
    ) -> io::Result<ContextSyncResult> {
        let mode = SyncMode {
            dry_run,
            review_every: None,
        };
        self.sync_checked(group_id, operations, if_version, by, mode, |_, _| Ok(()))
    }

    /// Authorize each operation against the preceding operations' in-memory
    /// result, under the same storage lock. Nothing is persisted on rejection.
    pub fn sync_checked(
        &self,
        group_id: &str,
        operations: &[Map<String, Value>],
        if_version: Option<&str>,
        by: &str,
        mode: SyncMode,
        authorize: impl FnMut(&ContextDoc, &Map<String, Value>) -> io::Result<()>,
    ) -> io::Result<ContextSyncResult> {
        let paths = self.paths(group_id)?;
        with_exclusive_lock(&paths.lock_file, || {
            migrate_legacy_json(&paths)?;
            let before = yaml_storage::load(&paths)?;
            let current_version = self.version(&before)?;
            if if_version.is_some_and(|expected| expected != current_version) {
                return Err(io::Error::other("version_conflict"));
            }
            let mut document = before.clone();
            let changes = apply_all(&mut document, operations, by, authorize).map_err(|error| {
                if error
                    .get_ref()
                    .is_some_and(|cause| cause.is::<super::TaskConflict>())
                {
                    error
                } else {
                    io::Error::new(io::ErrorKind::InvalidInput, error)
                }
            })?;
            let review_due = count_finished_tasks(&before, &mut document, mode.review_every);
            yaml_storage::touch_updated_at(&mut document);
            let version = if mode.dry_run {
                current_version
            } else {
                let state = yaml_storage::persist_diff(&paths, &before, &document)?;
                document.revision = state.global_rev;
                document.tasks_revision = state.tasks_rev;
                self.version(&document)?
            };
            Ok(ContextSyncResult {
                context: document,
                version,
                changes,
                dry_run: mode.dry_run,
                review_due,
            })
        })
    }

    /// Keep task ownership and the member's working state together until the
    /// caller commits the rename. Historical authorship stays unchanged.
    pub fn rename_actor_with_rollback(
        &self,
        group_id: &str,
        old: &str,
        new: &str,
        commit: impl FnOnce(&[String]) -> io::Result<()>,
    ) -> io::Result<()> {
        let paths = self.paths(group_id)?;
        with_exclusive_lock(&paths.lock_file, || {
            migrate_legacy_json(&paths)?;
            let before = yaml_storage::load(&paths)?;
            let mut next = before.clone();
            let mut changed = Vec::new();
            for task in &mut next.tasks {
                let mut touched = false;
                for key in ["assignee", "handoff_to"] {
                    if task.get(key).and_then(Value::as_str) == Some(old) {
                        task.insert(key.into(), Value::from(new));
                        touched = true;
                    }
                }
                if touched {
                    task.insert("updated_at".into(), Value::from(cccc_contracts::utc_now()));
                    if let Some(id) = task.get("id").and_then(Value::as_str) {
                        changed.push(id.to_owned());
                    }
                }
            }
            super::task_revision::advance(&before.tasks, &mut next.tasks)?;
            if next.agent_states.contains_key(new) {
                return Err(io::Error::other("destination already has agent state"));
            }
            if let Some(state) = next.agent_states.remove(old) {
                next.agent_states.insert(new.to_owned(), state);
            }
            let result =
                yaml_storage::persist_diff(&paths, &before, &next).and_then(|_| commit(&changed));
            if let Err(error) = result {
                yaml_storage::persist_diff(&paths, &next, &before).map_err(|rollback| {
                    io::Error::other(format!("{error}; context rollback failed: {rollback}"))
                })?;
                return Err(error);
            }
            Ok(())
        })
    }

    fn paths(&self, group_id: &str) -> io::Result<ContextPaths> {
        let groups = GroupStore::new(self.home.clone())?;
        Ok(ContextPaths::new(&groups.group_dir(group_id)?))
    }
}
