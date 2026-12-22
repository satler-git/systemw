//! Host-managed dynamic alarm buffer (systemw.md §4.7).
//!
//! The committed reservation and the fired-handler context share the KV
//! checkpoint transaction in the node orchestrator:
//!
//! - `set` replaces a reservation (pending), `clear` removes it; `get` sees
//!   pending writes.
//! - `begin_firing(fired_at)` marks the start of an alarm trigger invocation
//!   for the committed reservation `fired_at`. While the handler runs, `get`
//!   still returns the old reservation ("未消化").
//! - `pending_update()` is what the next checkpoint must persist together
//!   with the KV delta: a guest `set`/`clear` if present, otherwise a
//!   `Clear` that consumes the fired reservation, otherwise `None`.
//! - `commit_checkpoint()` applies that update to committed state and ends
//!   the firing context. `rollback()` (handler trap) discards staged changes
//!   and the firing context, leaving the old committed reservation intact.
//!
//! Retry/backoff scheduling is host/node state, not part of this buffer:
//! after a trap the reservation stays committed and is fired again by the
//! node with exponential backoff.

use systemw_domain::{AlarmUpdate, UnixMicros};
use thiserror::Error;

/// Error from an alarm operation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlarmError {
    /// The requested alarm time is zero or not in the future of the caller's
    /// local clock (`invalid-time` in the WIT contract).
    #[error("invalid alarm time {at:?}: must be after local time {local_now:?}")]
    InvalidTime {
        /// Requested alarm time.
        at: UnixMicros,
        /// Local time supplied by the host.
        local_now: UnixMicros,
    },
    /// No committed reservation matches the time being fired.
    #[error("no committed alarm reservation at {fired_at:?} (committed: {committed:?})")]
    NotReserved {
        /// Time the node intended to fire.
        fired_at: UnixMicros,
        /// Current committed reservation.
        committed: Option<UnixMicros>,
    },
}

/// Committed alarm + staged update + active firing context for one instance.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AlarmBuffer {
    committed: Option<UnixMicros>,
    staged: Option<AlarmUpdate>,
    firing: Option<UnixMicros>,
}

impl AlarmBuffer {
    /// Creates a buffer from committed state.
    pub fn new(committed: Option<UnixMicros>) -> Self {
        Self {
            committed,
            staged: None,
            firing: None,
        }
    }

    /// Visible alarm time (pending change wins; the fired reservation remains
    /// visible until a checkpoint consumes it).
    pub fn get(&self) -> Option<UnixMicros> {
        match self.staged {
            Some(AlarmUpdate::Set(at)) => Some(at),
            Some(AlarmUpdate::Clear) => None,
            None => self.committed,
        }
    }

    /// Committed alarm time, ignoring pending changes.
    pub fn committed(&self) -> Option<UnixMicros> {
        self.committed
    }

    /// Sets or replaces the dynamic alarm in the pending buffer.
    pub fn set(&mut self, at: UnixMicros, local_now: UnixMicros) -> Result<(), AlarmError> {
        if at.get() == 0 || at <= local_now {
            return Err(AlarmError::InvalidTime { at, local_now });
        }
        self.staged = Some(AlarmUpdate::Set(at));
        Ok(())
    }

    /// Clears the dynamic alarm in the pending buffer.
    pub fn clear(&mut self) {
        self.staged = Some(AlarmUpdate::Clear);
    }

    /// Marks the start of an alarm invocation for the committed reservation
    /// `fired_at`. Fails if the committed reservation differs.
    pub fn begin_firing(&mut self, fired_at: UnixMicros) -> Result<(), AlarmError> {
        if self.committed != Some(fired_at) {
            return Err(AlarmError::NotReserved {
                fired_at,
                committed: self.committed,
            });
        }
        self.firing = Some(fired_at);
        Ok(())
    }

    /// True when the next checkpoint must carry an alarm update (a staged
    /// set/clear or consumption of the fired reservation).
    pub fn has_pending(&self) -> bool {
        self.pending_update().is_some()
    }

    /// True while an alarm handler firing context is active.
    pub fn is_firing(&self) -> bool {
        self.firing.is_some()
    }

    /// Effective alarm update that must be persisted in the next checkpoint.
    pub fn pending_update(&self) -> Option<AlarmUpdate> {
        if let Some(change) = self.staged {
            return Some(change);
        }
        match (self.committed, self.firing) {
            (Some(committed), Some(fired)) if committed == fired => Some(AlarmUpdate::Clear),
            _ => None,
        }
    }

    /// Discards pending changes and ends the firing context, leaving the
    /// committed reservation unchanged (trap rollback / abort).
    pub fn rollback(&mut self) {
        self.staged = None;
        self.firing = None;
    }

    /// Applies the pending update to committed state and ends the firing
    /// context. The caller must have persisted the update atomically with
    /// the KV checkpoint first.
    pub fn commit_checkpoint(&mut self) -> Option<AlarmUpdate> {
        let update = self.pending_update()?;
        self.commit_persisted(Some(update))
    }

    /// Applies the exact update that was persisted for a checkpoint, ending
    /// the firing context, without recomputing it from current pending state.
    /// A newer staged change made while the checkpoint was being persisted is
    /// preserved for the next checkpoint.
    pub fn commit_persisted(&mut self, update: Option<AlarmUpdate>) -> Option<AlarmUpdate> {
        let update = update?;
        self.committed = update.apply();
        if self.staged == Some(update) {
            self.staged = None;
        }
        self.firing = None;
        Some(update)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(value: u64) -> UnixMicros {
        UnixMicros::new(value)
    }

    #[test]
    fn set_validates_time_replaces_and_rolls_back() {
        let mut alarm = AlarmBuffer::default();
        assert_eq!(alarm.get(), None);
        assert_eq!(
            alarm.set(at(0), at(10)),
            Err(AlarmError::InvalidTime {
                at: at(0),
                local_now: at(10)
            })
        );
        assert_eq!(
            alarm.set(at(10), at(10)),
            Err(AlarmError::InvalidTime {
                at: at(10),
                local_now: at(10)
            })
        );
        alarm.set(at(42), at(10)).unwrap();
        assert_eq!(alarm.get(), Some(at(42)));
        assert_eq!(alarm.committed(), None);
        assert_eq!(alarm.pending_update(), Some(AlarmUpdate::Set(at(42))));

        alarm.rollback();
        assert_eq!(alarm.get(), None);
        assert!(!alarm.has_pending());

        alarm.set(at(42), at(10)).unwrap();
        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Set(at(42))));
        assert_eq!(alarm.get(), Some(at(42)));
        assert!(!alarm.has_pending());

        // A later set replaces the committed reservation.
        alarm.set(at(99), at(50)).unwrap();
        assert_eq!(alarm.get(), Some(at(99)));
        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Set(at(99))));

        alarm.clear();
        assert_eq!(alarm.get(), None);
        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Clear));
        assert_eq!(alarm.committed(), None);
        assert_eq!(alarm.commit_checkpoint(), None);
    }

    #[test]
    fn fired_reservation_is_consumed_only_at_checkpoint() {
        let mut alarm = AlarmBuffer::new(Some(at(42)));
        assert_eq!(
            alarm.begin_firing(at(43)),
            Err(AlarmError::NotReserved {
                fired_at: at(43),
                committed: Some(at(42))
            })
        );
        alarm.begin_firing(at(42)).unwrap();
        assert!(alarm.is_firing());
        assert_eq!(alarm.get(), Some(at(42)), "still unconsumed while firing");
        assert_eq!(alarm.pending_update(), Some(AlarmUpdate::Clear));

        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Clear));
        assert_eq!(alarm.committed(), None);
        assert_eq!(alarm.get(), None);
        assert!(!alarm.is_firing());
        assert!(!alarm.has_pending());
    }

    #[test]
    fn guest_set_or_clear_overrides_consumption() {
        let mut alarm = AlarmBuffer::new(Some(at(42)));
        alarm.begin_firing(at(42)).unwrap();
        alarm.set(at(100), at(50)).unwrap();
        assert_eq!(alarm.pending_update(), Some(AlarmUpdate::Set(at(100))));
        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Set(at(100))));
        assert_eq!(alarm.committed(), Some(at(100)));
        assert!(!alarm.is_firing());

        let mut alarm = AlarmBuffer::new(Some(at(42)));
        alarm.begin_firing(at(42)).unwrap();
        alarm.clear();
        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Clear));
        assert_eq!(alarm.committed(), None);
        assert!(!alarm.is_firing());
    }

    #[test]
    fn trap_rollback_preserves_old_reservation_and_explicit_checkpoint_progress() {
        let mut alarm = AlarmBuffer::new(Some(at(42)));
        alarm.begin_firing(at(42)).unwrap();
        alarm.set(at(100), at(50)).unwrap();
        alarm.rollback();
        assert_eq!(alarm.committed(), Some(at(42)));
        assert_eq!(alarm.get(), Some(at(42)));
        assert!(!alarm.is_firing());
        assert!(!alarm.has_pending());

        // An explicit checkpoint inside the handler consumes the old
        // reservation; a later set is a new staged value that a trap discards.
        let mut alarm = AlarmBuffer::new(Some(at(42)));
        alarm.begin_firing(at(42)).unwrap();
        assert_eq!(alarm.commit_checkpoint(), Some(AlarmUpdate::Clear));
        assert_eq!(alarm.committed(), None);
        alarm.set(at(100), at(50)).unwrap();
        alarm.rollback();
        assert_eq!(alarm.committed(), None);
        assert_eq!(alarm.get(), None);
    }

    #[test]
    fn commit_persisted_applies_the_exact_update_and_preserves_newer_staged() {
        let mut alarm = AlarmBuffer::default();
        alarm.set(at(42), at(1)).unwrap();
        let persisted = alarm.pending_update();
        // A concurrent guest task replaces the staged alarm during persist.
        alarm.set(at(99), at(1)).unwrap();
        assert_eq!(
            alarm.commit_persisted(persisted),
            Some(AlarmUpdate::Set(at(42)))
        );
        assert_eq!(alarm.committed(), Some(at(42)));
        assert_eq!(alarm.get(), Some(at(99)));
        assert_eq!(alarm.pending_update(), Some(AlarmUpdate::Set(at(99))));

        // Consuming a fired reservation while a new alarm is staged keeps the
        // newer staged value and ends the firing context.
        let mut alarm = AlarmBuffer::new(Some(at(42)));
        alarm.begin_firing(at(42)).unwrap();
        let persisted = alarm.pending_update();
        alarm.set(at(100), at(50)).unwrap();
        assert_eq!(alarm.commit_persisted(persisted), Some(AlarmUpdate::Clear));
        assert_eq!(alarm.committed(), None);
        assert_eq!(alarm.get(), Some(at(100)));
        assert!(!alarm.is_firing());
        assert_eq!(alarm.pending_update(), Some(AlarmUpdate::Set(at(100))));
    }
}
