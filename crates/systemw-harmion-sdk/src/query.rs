//! Typed Query AST and its canonical `condition-json` encoding
//! (docs/harmion-ext-contract.md §3.6).

use serde_json::{Map, Value};

use crate::SdkError;

const MAX_DEPTH: usize = 16;
const MAX_TERMS: usize = 128;

/// Ordering operators for time and attribute comparisons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderOperator {
    /// Less than.
    Lt,
    /// Less than or equal.
    Lte,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Gte,
}

impl OrderOperator {
    /// Wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lt => "lt",
            Self::Lte => "lte",
            Self::Gt => "gt",
            Self::Gte => "gte",
        }
    }
}

/// Ordered comparison literal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderedValue {
    /// Exact decimal number text.
    Number(String),
    /// String value.
    String(String),
}

impl OrderedValue {
    /// Creates an exact decimal number literal.
    pub fn number(decimal: impl Into<String>) -> Self {
        Self::Number(decimal.into())
    }

    /// Creates a string literal.
    pub fn string(value: impl Into<String>) -> Self {
        Self::String(value.into())
    }
}

/// Predicate on one attribute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttributePredicate {
    /// Key exists (including null and empty string).
    Exists,
    /// Structural equality.
    Eq(Value),
    /// Ordered comparison.
    Compare {
        /// Comparison operator.
        operator: OrderOperator,
        /// Ordered literal.
        value: OrderedValue,
    },
    /// Array contains the value.
    Contains(Value),
    /// Array contains any of the values.
    ContainsAny(Vec<Value>),
    /// Array contains all of the values.
    ContainsAll(Vec<Value>),
}

impl AttributePredicate {
    /// Creates an existence predicate.
    pub fn exists() -> Self {
        Self::Exists
    }

    /// Creates an equality predicate.
    pub fn eq(value: impl Into<Value>) -> Self {
        Self::Eq(value.into())
    }

    /// Creates an ordered comparison predicate.
    pub fn compare(operator: OrderOperator, value: OrderedValue) -> Self {
        Self::Compare { operator, value }
    }

    /// Creates a containment predicate.
    pub fn contains(value: impl Into<Value>) -> Self {
        Self::Contains(value.into())
    }

    /// Creates a contains-any predicate.
    pub fn contains_any(values: impl IntoIterator<Item = Value>) -> Self {
        Self::ContainsAny(values.into_iter().collect())
    }

    /// Creates a contains-all predicate.
    pub fn contains_all(values: impl IntoIterator<Item = Value>) -> Self {
        Self::ContainsAll(values.into_iter().collect())
    }
}

/// Harmion Query/Subscribe condition AST.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Condition {
    /// Conjunction (empty is true on the host).
    And(Vec<Condition>),
    /// Disjunction (empty is false on the host).
    Or(Vec<Condition>),
    /// Negation.
    Not(Box<Condition>),
    /// Content has the named kind.
    Kind(String),
    /// Last selected field edit time comparison (Unix microseconds).
    LastEditedAt {
        /// Comparison operator.
        operator: OrderOperator,
        /// UTC Unix microseconds.
        utc_micros: i64,
    },
    /// Attribute predicate.
    Attribute {
        /// Attribute namespace.
        namespace: String,
        /// Attribute key.
        key: String,
        /// Predicate.
        predicate: AttributePredicate,
    },
    /// Content has a conflict.
    Conflicted,
}

impl Condition {
    /// Conjunction.
    pub fn and(items: impl IntoIterator<Item = Condition>) -> Self {
        Self::And(items.into_iter().collect())
    }

    /// Disjunction.
    pub fn or(items: impl IntoIterator<Item = Condition>) -> Self {
        Self::Or(items.into_iter().collect())
    }

    /// Negation.
    pub fn not(item: Condition) -> Self {
        Self::Not(Box::new(item))
    }

    /// Kind predicate.
    pub fn kind(name: impl Into<String>) -> Self {
        Self::Kind(name.into())
    }

    /// Last-edited-at predicate.
    pub fn last_edited_at(operator: OrderOperator, utc_micros: i64) -> Self {
        Self::LastEditedAt {
            operator,
            utc_micros,
        }
    }

    /// Attribute predicate.
    pub fn attribute(
        namespace: impl Into<String>,
        key: impl Into<String>,
        predicate: AttributePredicate,
    ) -> Self {
        Self::Attribute {
            namespace: namespace.into(),
            key: key.into(),
            predicate,
        }
    }

    /// Conflict predicate.
    pub fn conflicted() -> Self {
        Self::Conflicted
    }

    /// Serializes to a JSON tree after checking depth, term budget, and
    /// non-empty names required by the host.
    pub fn to_json_value(&self) -> Result<Value, SdkError> {
        let mut budget = MAX_TERMS;
        self.encode(0, &mut budget)
    }

    /// Serializes to the UTF-8 `condition-json` string accepted by
    /// `harmion:content` and `[ext.harmion.subscribe]`.
    pub fn to_json(&self) -> Result<String, SdkError> {
        let value = self.to_json_value()?;
        serde_json::to_string(&value)
            .map_err(|err| SdkError::InvalidCondition(format!("JSON encoding failed: {err}")))
    }

    fn encode(&self, depth: usize, budget: &mut usize) -> Result<Value, SdkError> {
        if depth > MAX_DEPTH {
            return Err(SdkError::InvalidCondition(format!(
                "condition depth exceeds {MAX_DEPTH}"
            )));
        }
        *budget = budget.checked_sub(1).ok_or_else(|| {
            SdkError::InvalidCondition(format!("condition exceeds {MAX_TERMS} terms"))
        })?;
        let mut object = Map::new();
        match self {
            Self::And(items) | Self::Or(items) => {
                let is_and = matches!(self, Self::And(_));
                object.insert(
                    "type".into(),
                    Value::String(if is_and { "and" } else { "or" }.into()),
                );
                let encoded = items
                    .iter()
                    .map(|item| item.encode(depth + 1, budget))
                    .collect::<Result<Vec<_>, _>>()?;
                object.insert("items".into(), Value::Array(encoded));
            }
            Self::Not(item) => {
                object.insert("type".into(), Value::String("not".into()));
                object.insert("item".into(), item.encode(depth + 1, budget)?);
            }
            Self::Kind(name) => {
                require_name(name, "kind name")?;
                object.insert("type".into(), Value::String("kind".into()));
                object.insert("name".into(), Value::String(name.clone()));
            }
            Self::LastEditedAt {
                operator,
                utc_micros,
            } => {
                object.insert("type".into(), Value::String("last-edited-at".into()));
                object.insert("operator".into(), Value::String(operator.as_str().into()));
                object.insert("utc-micros".into(), Value::from(*utc_micros));
            }
            Self::Attribute {
                namespace,
                key,
                predicate,
            } => {
                require_name(namespace, "attribute namespace")?;
                require_name(key, "attribute key")?;
                object.insert("type".into(), Value::String("attribute".into()));
                object.insert("namespace".into(), Value::String(namespace.clone()));
                object.insert("key".into(), Value::String(key.clone()));
                object.insert("predicate".into(), predicate.encode(budget)?);
            }
            Self::Conflicted => {
                object.insert("type".into(), Value::String("conflicted".into()));
            }
        }
        Ok(Value::Object(object))
    }
}

impl AttributePredicate {
    fn encode(&self, budget: &mut usize) -> Result<Value, SdkError> {
        let mut object = Map::new();
        match self {
            Self::Exists => {
                object.insert("type".into(), Value::String("exists".into()));
            }
            Self::Eq(value) => {
                object.insert("type".into(), Value::String("eq".into()));
                object.insert("value".into(), value.clone());
            }
            Self::Compare { operator, value } => {
                object.insert("type".into(), Value::String("compare".into()));
                object.insert("operator".into(), Value::String(operator.as_str().into()));
                let mut ordered = Map::new();
                match value {
                    OrderedValue::Number(decimal) => {
                        if !valid_decimal(decimal) {
                            return Err(SdkError::InvalidNumber(decimal.clone()));
                        }
                        ordered.insert("kind".into(), Value::String("number".into()));
                        ordered.insert("decimal".into(), Value::String(decimal.clone()));
                    }
                    OrderedValue::String(text) => {
                        ordered.insert("kind".into(), Value::String("string".into()));
                        ordered.insert("value".into(), Value::String(text.clone()));
                    }
                }
                object.insert("value".into(), Value::Object(ordered));
            }
            Self::Contains(value) => {
                object.insert("type".into(), Value::String("contains".into()));
                object.insert("value".into(), value.clone());
            }
            Self::ContainsAny(values) | Self::ContainsAll(values) => {
                let is_any = matches!(self, Self::ContainsAny(_));
                *budget = budget.checked_sub(values.len()).ok_or_else(|| {
                    SdkError::InvalidCondition(format!("condition exceeds {MAX_TERMS} terms"))
                })?;
                object.insert(
                    "type".into(),
                    Value::String(
                        if is_any {
                            "contains-any"
                        } else {
                            "contains-all"
                        }
                        .into(),
                    ),
                );
                object.insert("values".into(), Value::Array(values.clone()));
            }
        }
        Ok(Value::Object(object))
    }
}

fn require_name(value: &str, what: &str) -> Result<(), SdkError> {
    if value.is_empty() || value.len() > 4096 {
        return Err(SdkError::InvalidCondition(format!(
            "{what} must be 1..=4096 UTF-8 bytes"
        )));
    }
    Ok(())
}

fn valid_decimal(text: &str) -> bool {
    let text = text.strip_prefix('-').unwrap_or(text);
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => {
            let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return false;
            }
            let Ok(exponent) = exponent.parse::<i64>() else {
                return false;
            };
            (mantissa, Some(exponent))
        }
        None => (text, None),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => {
            if fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
                return false;
            }
            (integer, fraction)
        }
        None => (mantissa, ""),
    };
    if integer.is_empty()
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || (integer.len() > 1 && integer.starts_with('0'))
    {
        return false;
    }
    let digits = format!("{integer}{fraction}");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return true;
    }
    let coefficient = significant.trim_end_matches('0');
    let exponent = exponent.unwrap_or(0);
    let normalized = i128::from(exponent) - fraction.len() as i128
        + (significant.len() - coefficient.len()) as i128;
    normalized >= i128::from(i64::MIN) && normalized <= i128::from(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn builds_documented_ast_json() {
        let condition = Condition::and([
            Condition::kind("mote"),
            Condition::not(Condition::conflicted()),
            Condition::last_edited_at(OrderOperator::Gte, 1_766_155_539_000_000),
            Condition::attribute(
                "capture",
                "score",
                AttributePredicate::compare(
                    OrderOperator::Lt,
                    OrderedValue::number("9007199254740993"),
                ),
            ),
            Condition::attribute(
                "capture",
                "tags",
                AttributePredicate::contains_all([
                    json!("a"),
                    json!(1),
                    json!({"x": true}),
                    Value::Null,
                ]),
            ),
        ]);
        let text = condition.to_json().unwrap();
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["type"], "and");
        assert_eq!(value["items"][0], json!({"type": "kind", "name": "mote"}));
        assert_eq!(
            value["items"][1],
            json!({"type":"not","item":{"type":"conflicted"}})
        );
        assert_eq!(
            value["items"][2],
            json!({"type":"last-edited-at","operator":"gte","utc-micros":1766155539000000_i64})
        );
        assert!(text.contains("9007199254740993"));
        assert_eq!(
            value["items"][3]["predicate"]["value"],
            json!({"kind":"number","decimal":"9007199254740993"})
        );
    }

    #[test]
    fn rejects_bad_numbers_empty_names_and_overflowing_trees() {
        let predicate = AttributePredicate::compare(OrderOperator::Lt, OrderedValue::number("01"));
        let mut budget = MAX_TERMS;
        assert!(matches!(
            predicate.encode(&mut budget),
            Err(SdkError::InvalidNumber(_))
        ));
        assert!(Condition::kind("").to_json().is_err());
        assert!(
            Condition::attribute("", "k", AttributePredicate::exists())
                .to_json()
                .is_err()
        );
        let mut nested = Condition::conflicted();
        for _ in 0..18 {
            nested = Condition::not(nested);
        }
        assert!(nested.to_json().is_err());
        let too_many = Condition::and(std::iter::repeat_n(Condition::conflicted(), 129));
        assert!(too_many.to_json().is_err());
    }

    #[test]
    fn validates_normalized_exponent_bounds_like_the_host() {
        assert!(valid_decimal("1e9223372036854775807"));
        assert!(valid_decimal("1e-9223372036854775808"));
        assert!(valid_decimal("0e9223372036854775807"));
        assert!(!valid_decimal("10e9223372036854775807"));
        assert!(!valid_decimal("1e9223372036854775808"));
        assert!(!valid_decimal("1e-9223372036854775809"));
    }
}
