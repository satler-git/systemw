//! Alarm update shared by the runtime buffer and the persistent store
//! (systemw.md §4.7).

use serde::{Deserialize, Serialize};

use crate::UnixMicros;

/// One change to the committed dynamic alarm reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AlarmUpdate {
    /// Set/replace the alarm at the given time.
    Set(UnixMicros),
    /// Clear the alarm reservation.
    Clear,
}

impl AlarmUpdate {
    /// Resulting committed alarm value after applying this update.
    pub fn apply(self) -> Option<UnixMicros> {
        match self {
            Self::Set(at) => Some(at),
            Self::Clear => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updates_replace_or_clear() {
        assert_eq!(
            AlarmUpdate::Set(UnixMicros::new(20)).apply(),
            Some(UnixMicros::new(20))
        );
        assert_eq!(AlarmUpdate::Clear.apply(), None);
    }
}
