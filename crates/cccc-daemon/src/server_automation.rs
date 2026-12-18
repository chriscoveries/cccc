use cccc_core::{GroupStore, HomeLayout};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};

use crate::dispatch_concurrency::DispatchLocks;
use crate::dispatch_timing::Work;
use crate::ops::{actor_delivery, automation_runtime};
use crate::session_owner::OwnerObservations;

const GROUP_CONCURRENCY: usize = 4;
const WAKE_GROUPS_PER_PASS: usize = 8;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(250);

#[cfg(test)]
static WAKE_PASSES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

pub struct AutomationScheduler {
    task: Option<JoinHandle<()>>,
    wake_task: Option<JoinHandle<()>>,
    wake_active: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    last_unread_tick: Instant,
}

impl AutomationScheduler {
    const UNREAD_INTERVAL: Duration = Duration::from_secs(60);

    pub fn new() -> Self {
        Self {
            task: None,
            wake_task: None,
            wake_active: Arc::new(AtomicBool::new(false)),
            cancelled: Arc::new(AtomicBool::new(false)),
            last_unread_tick: Instant::now(),
        }
    }

    pub fn trigger(&mut self, home: HomeLayout, locks: DispatchLocks) {
        if self.task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        self.task.take();
        let include_unread = self.take_unread_due();
        self.task = Some(tokio::spawn(run(
            home,
            locks,
            include_unread,
            Arc::clone(&self.cancelled),
        )));
    }

    pub fn trigger_wake(&mut self, home: HomeLayout, locks: DispatchLocks) {
        if self.cancelled.load(Ordering::Acquire) {
            return;
        }
        if self
            .wake_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        self.wake_task.take();
        let (groups, _) = actor_delivery::take_wake_groups(WAKE_GROUPS_PER_PASS);
        if groups.is_empty() {
            self.wake_active.store(false, Ordering::Release);
            return;
        }
        self.wake_task = Some(tokio::spawn(run_wake(
            home,
            locks,
            groups,
            Arc::clone(&self.wake_active),
            Arc::clone(&self.cancelled),
        )));
    }

    pub async fn finish(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        for task in [self.task.take(), self.wake_task.take()] {
            if let Some(mut task) = task
                && tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut task)
                    .await
                    .is_err()
            {
                task.abort();
                let _ = task.await;
                tracing::warn!(
                    "automation shutdown timed out; cancelled the active maintenance task"
                );
            }
        }
    }

    fn take_unread_due(&mut self) -> bool {
        if self.last_unread_tick.elapsed() < Self::UNREAD_INTERVAL {
            return false;
        }
        self.last_unread_tick = Instant::now();
        true
    }
}

struct WakeGuard {
    active: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
}

impl Drop for WakeGuard {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
        if !self.cancelled.load(Ordering::Acquire) && actor_delivery::has_wake_groups() {
            actor_delivery::wake_notifier().notify_one();
        }
    }
}

async fn run_wake(
    home: HomeLayout,
    locks: DispatchLocks,
    groups: Vec<String>,
    active: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
) {
    #[cfg(test)]
    WAKE_PASSES.fetch_add(1, Ordering::AcqRel);
    let _guard = WakeGuard {
        active,
        cancelled: Arc::clone(&cancelled),
    };
    if cancelled.load(Ordering::Acquire) || groups.is_empty() {
        return;
    }
    drain_local_completions(&home, &locks, &groups, &cancelled).await;
    if cancelled.load(Ordering::Acquire) {
        return;
    }
    let observed = Arc::new(OwnerObservations::default());
    let semaphore = Arc::new(Semaphore::new(GROUP_CONCURRENCY));
    let mut tasks = JoinSet::new();
    for group_id in groups {
        if cancelled.load(Ordering::Acquire) {
            break;
        }
        let Ok(permit) = semaphore.clone().acquire_owned().await else {
            break;
        };
        let home = home.clone();
        let locks = locks.clone();
        let observed = Arc::clone(&observed);
        let task_cancelled = Arc::clone(&cancelled);
        tasks.spawn(async move {
            let (prepare_home, prepare_group, prepare_observed) =
                (home.clone(), group_id.clone(), Arc::clone(&observed));
            let prepared = tokio::task::spawn_blocking(move || {
                let group = GroupStore::new(prepare_home.clone())
                    .and_then(|store| store.load(&prepare_group))
                    .ok()?;
                let drain = actor_delivery::prepare_drain(&prepare_home, &group, &prepare_observed);
                Some((group, drain))
            })
            .await
            .ok()
            .flatten();
            let Some((prepared_group, prepared_drain)) = prepared else {
                return;
            };
            if task_cancelled.load(Ordering::Acquire) {
                return;
            }
            let started = Instant::now();
            let lock = locks.group_write(&group_id).await.timed(started);
            if task_cancelled.load(Ordering::Acquire) {
                return;
            }
            let _ = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                lock.run(Work::Maintenance("delivery_wake_drain", &group_id), || {
                    if task_cancelled.load(Ordering::Acquire) {
                        return;
                    }
                    let Ok(group) =
                        GroupStore::new(home.clone()).and_then(|store| store.load(&group_id))
                    else {
                        return;
                    };
                    if group.generation != prepared_group.generation {
                        return;
                    }
                    let current = group == prepared_group && observed.is_current();
                    actor_delivery::apply_drain(&home, &group, &observed, prepared_drain, current);
                });
            })
            .await;
        });
    }
    while tasks.join_next().await.is_some() {}
}

async fn run(
    home: HomeLayout,
    locks: DispatchLocks,
    include_unread: bool,
    cancelled: Arc<AtomicBool>,
) {
    if cancelled.load(Ordering::Acquire) {
        return;
    }
    let pending = automation_runtime::pending_delivery_group_ids();
    drain_local_completions(&home, &locks, &pending, &cancelled).await;
    if cancelled.load(Ordering::Acquire) {
        return;
    }
    let observed_home = home.clone();
    let observation = tokio::task::spawn_blocking(move || {
        let local = automation_runtime::prepare_local_exited(&observed_home);
        let owners = crate::session_owner::observe_owners_for_maintenance(&observed_home)
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "maintenance owner observation failed");
                OwnerObservations::unavailable(&observed_home)
            });
        (local, owners)
    })
    .await;
    let (local, observed) = match observation {
        Ok(observation) => observation,
        Err(error) => {
            tracing::warn!(%error, "maintenance owner observation task failed");
            (BTreeMap::new(), OwnerObservations::unavailable(&home))
        }
    };
    if cancelled.load(Ordering::Acquire) {
        return;
    }
    let mut group_ids = discover_groups(home.clone(), locks.clone())
        .await
        .into_iter()
        .collect::<BTreeSet<_>>();
    group_ids.extend(automation_runtime::pending_delivery_group_ids());
    group_ids.extend(local.keys().cloned());
    group_ids.extend(observed.exit_group_ids());
    run_groups(
        home,
        locks,
        include_unread,
        group_ids,
        local,
        Arc::new(observed),
        cancelled,
    )
    .await;
}

async fn drain_local_completions(
    home: &HomeLayout,
    locks: &DispatchLocks,
    groups: &[String],
    cancelled: &AtomicBool,
) {
    let semaphore = Arc::new(Semaphore::new(GROUP_CONCURRENCY));
    let mut tasks = JoinSet::new();
    for group_id in groups {
        let Ok(permit) = semaphore.clone().acquire_owned().await else {
            break;
        };
        if cancelled.load(Ordering::Acquire) {
            break;
        }
        let (home, locks, group_id) = (home.clone(), locks.clone(), group_id.clone());
        tasks.spawn(async move {
            let started = Instant::now();
            let lock = locks.group_write(&group_id).await.timed(started);
            let _ = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                lock.run(Work::Maintenance("delivery_drain", &group_id), || {
                    actor_delivery::drain_local_completions(&home, &group_id);
                });
            })
            .await;
        });
    }
    while tasks.join_next().await.is_some() {}
}

async fn run_groups(
    home: HomeLayout,
    locks: DispatchLocks,
    include_unread: bool,
    group_ids: BTreeSet<String>,
    mut exited: BTreeMap<String, Vec<cccc_runtime::SessionStatus>>,
    observed: Arc<OwnerObservations>,
    cancelled: Arc<AtomicBool>,
) {
    let semaphore = Arc::new(Semaphore::new(GROUP_CONCURRENCY));
    let mut tasks = JoinSet::new();
    for group_id in group_ids {
        if cancelled.load(Ordering::Acquire) {
            break;
        }
        let group_exits = exited.remove(&group_id).unwrap_or_default();
        let permit = semaphore.clone().acquire_owned().await;
        let Ok(concurrency_permit) = permit else {
            break;
        };
        let home = home.clone();
        let locks = locks.clone();
        let task_cancelled = Arc::clone(&cancelled);
        let observed = Arc::clone(&observed);
        tasks.spawn(async move {
            let (prepare_home, prepare_group, prepare_observed) =
                (home.clone(), group_id.clone(), observed.clone());
            let prepared = tokio::task::spawn_blocking(move || {
                automation_runtime::prepare_maintenance(
                    &prepare_home,
                    &prepare_group,
                    include_unread,
                    &prepare_observed,
                )
            })
            .await
            .ok()
            .flatten();
            if task_cancelled.load(Ordering::Acquire) {
                return;
            }
            let started = Instant::now();
            let lock = locks.group_write(&group_id).await.timed(started);
            if task_cancelled.load(Ordering::Acquire) {
                return;
            }
            let _ = tokio::task::spawn_blocking(move || {
                let _concurrency_permit = concurrency_permit;
                lock.run(
                    Work::Maintenance("automation_group_tick", &group_id),
                    || {
                        if task_cancelled.load(Ordering::Acquire) {
                            return;
                        }
                        automation_runtime::maintain_group(
                            &home,
                            &group_id,
                            group_exits,
                            &observed,
                        );
                        if task_cancelled.load(Ordering::Acquire) {
                            return;
                        }
                        if let Some(prepared) = prepared {
                            automation_runtime::apply_maintenance(
                                &home,
                                prepared,
                                &observed,
                                &task_cancelled,
                            );
                        }
                    },
                );
            })
            .await;
        });
    }
    while tasks.join_next().await.is_some() {}
}

async fn discover_groups(home: HomeLayout, locks: DispatchLocks) -> Vec<String> {
    let lock = locks.global_read().await;
    tokio::task::spawn_blocking(move || {
        let _lock = lock;
        crate::ops::automation_runtime::group_ids(&home)
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cccc_contracts::{Actor, DaemonRequest, Event, GroupState};
    use cccc_core::ledger;
    use serde_json::{Map, json};

    #[test]
    fn unread_work_runs_at_most_once_per_interval() {
        let mut scheduler = AutomationScheduler {
            task: None,
            wake_task: None,
            wake_active: Arc::new(AtomicBool::new(false)),
            cancelled: Arc::new(AtomicBool::new(false)),
            last_unread_tick: Instant::now() - AutomationScheduler::UNREAD_INTERVAL,
        };
        assert!(scheduler.take_unread_due());
        assert!(!scheduler.take_unread_due());
    }

    #[tokio::test]
    async fn a_busy_group_does_not_block_global_reads_during_automation() {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let group = GroupStore::new(home.clone())
            .expect("store")
            .create("automation", "")
            .expect("group");
        let locks = DispatchLocks::default();
        let blocked = locks.group_write(&group.group_id).await;
        let task = tokio::spawn(run_groups(
            home,
            locks.clone(),
            false,
            BTreeSet::from([group.group_id]),
            BTreeMap::new(),
            Arc::new(OwnerObservations::default()),
            Arc::new(AtomicBool::new(false)),
        ));
        tokio::time::sleep(Duration::from_millis(20)).await;

        let request = DaemonRequest {
            v: 1,
            op: "group_list".into(),
            args: json!({}).as_object().cloned().unwrap_or_else(Map::new),
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(50), locks.acquire(&request))
                .await
                .is_ok(),
            "automation must not queue a global writer behind one busy group"
        );
        drop(blocked);
        task.await.expect("automation task");
    }

    #[tokio::test]
    async fn shutdown_cancels_a_stalled_automation_task() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let mut scheduler = AutomationScheduler {
            task: Some(tokio::spawn(async move {
                let _ = tokio::task::spawn_blocking(move || {
                    while !worker_cancelled.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                })
                .await;
            })),
            wake_task: None,
            wake_active: Arc::new(AtomicBool::new(false)),
            cancelled,
            last_unread_tick: Instant::now(),
        };

        tokio::time::timeout(Duration::from_secs(1), scheduler.finish())
            .await
            .expect("automation shutdown must be bounded");
        assert!(scheduler.task.is_none());
    }

    #[test]
    fn wake_drain_respects_per_pass_group_bound() {
        let prefix = format!("g_wake_bound_{}", uuid::Uuid::new_v4().simple());
        let expected = (0..(WAKE_GROUPS_PER_PASS + 3))
            .map(|i| format!("{prefix}_{i:02}"))
            .collect::<Vec<_>>();
        for group_id in &expected {
            actor_delivery::wake_group_for_test(group_id);
        }
        let (first_batch, has_more) = actor_delivery::take_wake_groups(WAKE_GROUPS_PER_PASS);
        assert_eq!(first_batch.len(), WAKE_GROUPS_PER_PASS);
        assert!(has_more);
        let mut drained = first_batch;
        while actor_delivery::has_wake_groups() {
            let (next, _) = actor_delivery::take_wake_groups(WAKE_GROUPS_PER_PASS);
            if next.is_empty() {
                break;
            }
            drained.extend(next);
        }
        for group_id in &expected {
            assert!(drained.contains(group_id));
        }
    }

    #[tokio::test]
    async fn freeing_slot_in_full_in_flight_table_wakes_and_refills_before_tick() {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let store = GroupStore::new(home.clone()).expect("store");
        let mut group = store.create("wake-refill", "").expect("group");
        let mut actor = Actor::new("peer1");
        actor.external_session_id = "ext-session-1".into();
        group.actors.push(actor.clone());
        group.running = true;
        group.state = GroupState::Active;
        store.save(&group).expect("save group");
        let mut event = Event::new("chat.message", &group.group_id);
        event.by = "user".into();
        event.data = json!({"to":["peer1"],"text":"queued while full","message_mode":"send"})
            .as_object()
            .expect("message")
            .clone();
        ledger::append(&store.ledger_path(&group.group_id).expect("ledger"), &event)
            .expect("append event");

        actor_delivery::seed_full_in_flight_with_refill_for_test(&group.group_id, &actor.id);
        assert!(actor_delivery::has_pending_refill_for_test(
            &group.group_id,
            &actor.id
        ));
        assert!(!actor_delivery::has_wake_group_for_test(&group.group_id));

        let locks = DispatchLocks::default();
        let mut scheduler = AutomationScheduler::new();
        actor_delivery::release_in_flight_slot_for_test(&group.group_id, &actor.id, "fill-0");
        assert!(
            actor_delivery::has_wake_group_for_test(&group.group_id),
            "freeing a slot in a full in-flight table must wake that group"
        );

        let deadline = Instant::now() + Duration::from_secs(2);
        while actor_delivery::has_pending_refill_for_test(&group.group_id, &actor.id) {
            assert!(
                Instant::now() < deadline,
                "wake drain did not refill freed slot before tick"
            );
            scheduler.trigger_wake(home.clone(), locks.clone());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            scheduler.task.is_none(),
            "refill must not require the periodic tick"
        );
        scheduler.finish().await;
        actor_delivery::shutdown_group(&group.group_id);
    }

    #[tokio::test]
    async fn sustained_wakes_do_not_postpone_periodic_unread_check() {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let store = GroupStore::new(home.clone()).expect("store");
        let group = store.create("sustained-wakes", "").expect("group");
        let locks = DispatchLocks::default();
        let held = locks.group_write(&group.group_id).await;
        let due_before = Instant::now() - AutomationScheduler::UNREAD_INTERVAL;
        let mut scheduler = AutomationScheduler {
            task: None,
            wake_task: None,
            wake_active: Arc::new(AtomicBool::new(false)),
            cancelled: Arc::new(AtomicBool::new(false)),
            last_unread_tick: due_before,
        };

        let mut periodic = tokio::time::interval(Duration::from_millis(15));
        periodic.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        periodic.tick().await;
        actor_delivery::wake_group_for_test(&group.group_id);
        scheduler.trigger_wake(home.clone(), locks.clone());
        let mut wakes = 0usize;
        let deadline = Instant::now() + Duration::from_secs(2);
        while scheduler.last_unread_tick == due_before {
            assert!(
                Instant::now() < deadline,
                "sustained wakes must not postpone the periodic unread check"
            );
            actor_delivery::wake_group_for_test(&group.group_id);
            tokio::select! {
                _ = periodic.tick() => {
                    scheduler.trigger(home.clone(), locks.clone());
                }
                _ = actor_delivery::wake_notifier().notified() => {
                    wakes += 1;
                    scheduler.trigger_wake(home.clone(), locks.clone());
                    tokio::task::yield_now().await;
                }
            }
        }
        assert!(wakes > 0 && scheduler.wake_task.is_some());
        drop(held);
        scheduler.finish().await;
        actor_delivery::shutdown_group(&group.group_id);
    }

    #[tokio::test]
    async fn repeated_refill_source_read_errors_do_not_busy_loop_wake_passes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(temp.path().join("home")).expect("home");
        let store = GroupStore::new(home.clone()).expect("store");
        let mut group = store.create("refill error loop", "").expect("group");
        let mut actor = Actor::new("peer1");
        actor.external_session_id = "ext-session-1".into();
        group.actors.push(actor.clone());
        store.save(&group).expect("save actor");
        let ledger_path = store.ledger_path(&group.group_id).expect("ledger");
        let _ = std::fs::remove_file(&ledger_path);
        std::fs::create_dir_all(&ledger_path).expect("replace ledger with dir to force read error");

        let locks = DispatchLocks::default();
        let mut scheduler = AutomationScheduler::new();
        let before = WAKE_PASSES.load(Ordering::Acquire);

        actor_delivery::dispatch_unread(&home, &group, &actor.id);
        assert!(actor_delivery::has_wake_groups());
        scheduler.trigger_wake(home.clone(), locks.clone());

        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => break,
                _ = actor_delivery::wake_notifier().notified() => {
                    scheduler.trigger_wake(home.clone(), locks.clone());
                }
            }
        }

        scheduler.finish().await;
        actor_delivery::shutdown_group(&group.group_id);
        let passes = WAKE_PASSES.load(Ordering::Acquire).saturating_sub(before);
        assert!(
            (1..=2).contains(&passes),
            "expected 1..=2 bounded wake passes in 500 ms on persistent source read error, got {passes}"
        );
    }
}
