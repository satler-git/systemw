//! The node's single wall-clock entry point.
//!
//! Every lease, checkpoint, and log timestamp in `systemw-node` goes through
//! [`now_micros`]. Keeping one definition avoids the previous situation where
//! four modules each had their own copy with the same silent-failure policy.
//!
//! # Failure policy
//!
//! An unreadable clock (the system time is before the Unix epoch) returns
//! [`i64::MAX`] rather than `0`. This is deliberately **fail closed**: the
//! value feeds the ownership gate `now < control.lease_until` (see
//! `StoreCheckpointSink::persist_inner`), so a zero would mean "the lease is
//! still valid" and would let an expired owner keep writing. `i64::MAX` makes
//! the lease read as expired, which stops execution instead.

use std::time::{SystemTime, UNIX_EPOCH};

/// Current time in microseconds since the Unix epoch.
///
/// Returns [`i64::MAX`] when the clock is unreadable; see the module docs for
/// why that direction is the safe one.
pub(crate) fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_micros_is_a_plausible_current_timestamp() {
        // Sanity check: some time after 2020-01-01 and not the fail-closed
        // sentinel.
        let now = now_micros();
        assert!(now > 1_577_836_800_000_000, "{now}");
        assert_ne!(now, i64::MAX);
    }
}
