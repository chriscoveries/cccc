//! Backpressure for early Mail notices. Mail is meant not to interrupt work.
//! A notice the unread tick sent early, because the Actor looked idle, carries
//! `deliver_by`: the time the busy delay would have sent it anyway. Until then a
//! batch made only of such notices is admitted to a managed Actor only while it
//! is idle; otherwise it is withheld: the delivery is withdrawn without sending
//! anything, and the unread tick issues a fresh notice once the Actor is idle,
//! provided the Mail is still unread, so Mail read in the meantime is never
//! announced. A held notice does not wait in the delivery queue; if recording
//! the withdrawal fails, only the record is retried. As for any delivery, a
//! daemon that dies between claiming a notice and recording its outcome leaves
//! it ambiguous, and that notice is not re-issued.
//!
//! Idle is what the Runtime reports: no turn running and not waiting for
//! approval. An early notice is held while the Runtime reports work when it is
//! admitted. Admission and the terminal write are not atomic, and a delivery
//! written moments before the Runtime starts on it can share its turn with a
//! notice; that window is accepted for simplicity.

use cccc_contracts::Event;
use chrono::{DateTime, Utc};
use serde_json::Value;

use super::{BatchSubmission, Session};
use std::collections::{BTreeMap, BTreeSet};
use std::io;

const MAX_TRACKED_TURNS: usize = 64;

#[derive(Default)]
pub(super) struct TurnCut {
    sequence: u64,
    admitting: usize,
    pending: BTreeMap<u64, Option<String>>,
    completed_before_receipt: BTreeSet<String>,
    cutting: bool,
    uncertain: bool,
}

impl TurnCut {
    fn admit(&mut self) -> Option<u64> {
        if self.cutting {
            return None;
        }
        self.sequence = self.sequence.checked_add(1)?;
        self.admitting += 1;
        if self.pending.len() < MAX_TRACKED_TURNS {
            self.pending.insert(self.sequence, None);
        } else {
            self.uncertain = true;
        }
        Some(self.sequence)
    }

    fn bind(&mut self, sequence: u64, turn: &str) {
        let Some(pending) = self.pending.get_mut(&sequence) else {
            return;
        };
        if self.completed_before_receipt.contains(turn) {
            self.pending.remove(&sequence);
        } else {
            *pending = Some(turn.into());
        }
    }

    fn finish_admission(&mut self, sequence: u64, result: BatchSubmission) {
        self.admitting -= 1;
        if matches!(
            result,
            BatchSubmission::Deferred | BatchSubmission::Withheld
        ) {
            self.pending.remove(&sequence);
        }
        if self.admitting == 0 {
            self.completed_before_receipt.clear();
        }
    }

    fn settled(&mut self, turn: &str) {
        self.pending
            .retain(|_, pending| pending.as_deref() != Some(turn));
        if self.pending.values().any(Option::is_none) {
            if self.completed_before_receipt.len() < MAX_TRACKED_TURNS {
                self.completed_before_receipt.insert(turn.into());
            } else {
                self.uncertain = true;
            }
        }
    }

    pub(super) fn idle_generation(&self, generation: &str, idle: bool) -> Option<String> {
        (idle && self.admitting == 0 && self.pending.is_empty() && !self.cutting && !self.uncertain)
            .then(|| format!("{generation}:{}", self.sequence))
    }

    fn reserve(&mut self, generation: &str, expected: &str, idle: bool) -> bool {
        if self.idle_generation(generation, idle).as_deref() != Some(expected) {
            return false;
        }
        self.cutting = true;
        true
    }
}

/// An early Mail notice whose `deliver_by` has not passed yet.
fn held_notice(event: &Event, now: DateTime<Utc>) -> bool {
    event.kind == "system.notify"
        && event.data.get("kind").and_then(Value::as_str) == Some("mail_notice")
        && event
            .data
            .get("context")
            .and_then(|context| context.get("deliver_by"))
            .and_then(Value::as_str)
            .and_then(|deadline| DateTime::parse_from_rfc3339(deadline).ok())
            .is_some_and(|deadline| now < deadline)
}

/// Batches with any other event carry work the sender wants delivered now.
pub(super) fn held_batch(events: &[Event], now: DateTime<Utc>) -> bool {
    !events.is_empty() && events.iter().all(|event| held_notice(event, now))
}

impl Session {
    fn cut_idle(&self) -> bool {
        self.running()
            && self.managed.structured_only()
            && self.viewer.try_lock().is_ok_and(|viewer| viewer.is_none())
            && !self.has_terminal.load(std::sync::atomic::Ordering::Acquire)
            && !self.managed.has_cancellable_prompt()
            && self.ready_for_mail_notice()
    }

    pub(super) fn idle_turn_generation(&self) -> Option<String> {
        let gate = self.turn_cut.lock().ok()?;
        gate.idle_generation(self.managed.generation(), self.cut_idle())
    }

    pub(super) fn reserve_idle_cut(&self, expected: &str) -> io::Result<()> {
        let mut gate = self.turn_cut.lock().map_err(|_| super::poisoned())?;
        if gate.reserve(self.managed.generation(), expected, self.cut_idle()) {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "actor is busy, idle state is unavailable, or its turn generation changed",
        ))
    }

    pub(super) fn record_admitted_turn(&self, sequence: u64, turn: &str) {
        if let Ok(mut gate) = self.turn_cut.lock() {
            gate.bind(sequence, turn);
        }
    }

    pub(super) fn record_replayed_admission(&self, sequence: u64) {
        if let Ok(mut gate) = self.turn_cut.lock() {
            // The original admission owns the turn, including its settlement.
            gate.pending.remove(&sequence);
        }
    }

    pub(super) fn record_completed_turn(&self, turn: &str) {
        if let Ok(mut gate) = self.turn_cut.lock() {
            gate.settled(turn);
        }
    }

    pub(super) fn ready_for_mail_notice(&self) -> bool {
        self.active_turn.lock().is_ok_and(|turn| turn.is_none())
            && self.status.lock().is_ok_and(|state| state.status == "idle")
    }

    /// Submit `events` unless they are held notices the Actor is not ready
    /// for, which are withheld instead.
    pub(super) fn admit_batch(
        &self,
        events: &[Event],
        submit: impl FnOnce(u64) -> BatchSubmission,
    ) -> BatchSubmission {
        if held_batch(events, Utc::now()) && !self.ready_for_mail_notice() {
            return BatchSubmission::Withheld;
        }
        let admission = self.turn_cut.lock().ok().and_then(|mut gate| {
            if self.stopped.load(std::sync::atomic::Ordering::Acquire) {
                return None;
            }
            gate.admit()
        });
        let Some(sequence) = admission else {
            return BatchSubmission::Deferred;
        };
        let result = submit(sequence);
        if let Ok(mut gate) = self.turn_cut.lock() {
            gate.finish_admission(sequence, result);
        }
        result
    }
}

#[cfg(test)]
mod cut_tests {
    use super::*;
    use std::sync::{Barrier, Mutex};

    #[test]
    fn a_delivery_admitted_after_idle_observation_fences_out_the_cut() {
        let session_generation = "fixture-session";
        let gate = Mutex::new(TurnCut::default());
        let observed = gate
            .lock()
            .expect("gate")
            .idle_generation(session_generation, true)
            .expect("idle token");
        let admitted = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                assert!(gate.lock().expect("gate").admit().is_some());
                admitted.wait();
            });
            admitted.wait();
            let mut gate = gate.lock().expect("gate");
            // The provider may still display idle because it has not received
            // the just-admitted input. The older cut still loses.
            assert!(!gate.reserve(session_generation, &observed, true));
            assert!(!gate.cutting);
            assert_eq!(gate.admitting, 1);
        });
    }

    #[test]
    fn a_reserved_cut_fences_out_delivery_and_unknown_idle_refuses() {
        let session_generation = "fixture-session";
        let gate = Mutex::new(TurnCut::default());
        let observed = gate
            .lock()
            .expect("gate")
            .idle_generation(session_generation, true)
            .expect("idle token");
        let cut = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                cut.wait();
                assert!(gate.lock().expect("gate").admit().is_none());
            });
            {
                let mut gate = gate.lock().expect("gate");
                assert!(!gate.reserve(session_generation, &observed, false));
                assert!(!gate.reserve("replacement-session", &observed, true));
                assert!(gate.reserve(session_generation, &observed, true));
            }
            cut.wait();
        });
    }
}
