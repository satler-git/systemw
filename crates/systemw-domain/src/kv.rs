//! KV checkpoint delta shared by the runtime buffer and the persistent store.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// One KV mutation in a checkpoint delta.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum KvMutation {
    /// Insert or overwrite a value.
    Put {
        /// Key (UTF-8).
        key: String,
        /// Raw value bytes.
        value: Vec<u8>,
    },
    /// Delete a key (missing key is a no-op).
    Delete {
        /// Key (UTF-8).
        key: String,
    },
}

impl KvMutation {
    /// Key affected by this mutation.
    pub fn key(&self) -> &str {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }
}

/// Set of mutations committed atomically by one `checkpoint()`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvDelta {
    /// Mutations to apply in order.
    #[serde(default)]
    pub mutations: Vec<KvMutation>,
}

impl KvDelta {
    /// Creates a delta from mutations.
    pub fn new(mutations: Vec<KvMutation>) -> Self {
        Self { mutations }
    }

    /// True when no mutation is pending.
    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    /// Number of mutations.
    pub fn len(&self) -> usize {
        self.mutations.len()
    }

    /// Applies this delta to an in-memory key/value map.
    pub fn apply_to(&self, map: &mut BTreeMap<String, Vec<u8>>) {
        for mutation in &self.mutations {
            match mutation {
                KvMutation::Put { key, value } => {
                    map.insert(key.clone(), value.clone());
                }
                KvMutation::Delete { key } => {
                    map.remove(key);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn applying_a_delta_is_ordered_put_then_delete() {
        let mut map = BTreeMap::new();
        map.insert("old".to_owned(), vec![1]);
        let delta = KvDelta::new(vec![
            KvMutation::Put {
                key: "a".to_owned(),
                value: vec![2],
            },
            KvMutation::Delete {
                key: "old".to_owned(),
            },
            KvMutation::Put {
                key: "a".to_owned(),
                value: vec![3],
            },
        ]);
        delta.apply_to(&mut map);
        assert_eq!(map.get("a"), Some(&vec![3]));
        assert!(!map.contains_key("old"));
    }
}
