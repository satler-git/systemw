//! Trigger kinds and execution-mode classification (systemw.md §4.3, §4.5).

use systemw_domain::ExtId;

/// Kinds of trigger that can invoke an instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TriggerKind {
    /// `wasi:http/handler`: request-driven, idle exit.
    Http,
    /// `systemw:trigger/scheduled`: cron-driven periodic execution.
    Scheduled,
    /// `systemw:trigger/oneshot`: manual / single-shot execution.
    Oneshot,
    /// `systemw:trigger/simple`: resident loop with cooperative drain.
    Simple,
    /// `systemw:trigger/alarm`: dynamic state-dependent alarm.
    Alarm,
    /// Extension-defined trigger source (e.g. Harmion Subscribe).
    Extension(ExtId),
}

impl TriggerKind {
    /// True for the resident loop, which stays alive and owns its lifecycle.
    pub fn is_resident(&self) -> bool {
        matches!(self, Self::Simple)
    }

    /// True for triggers whose handler runs once and auto-checkpoints on return.
    pub fn is_event_driven(&self) -> bool {
        !self.is_resident()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_simple_is_resident() {
        assert!(TriggerKind::Simple.is_resident());
        assert!(!TriggerKind::Simple.is_event_driven());
        for kind in [
            TriggerKind::Http,
            TriggerKind::Scheduled,
            TriggerKind::Oneshot,
            TriggerKind::Alarm,
            TriggerKind::Extension(ExtId::parse("harmion").unwrap()),
        ] {
            assert!(!kind.is_resident());
            assert!(kind.is_event_driven());
        }
    }
}
