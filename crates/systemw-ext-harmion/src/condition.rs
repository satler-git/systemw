//! Typed Query AST JSON decoding (docs/harmion-ext-contract.md §3.6).

use harmion_client::protocol::domain::{AttributeKey, AttributeValue, Number};
use harmion_client::protocol::query::{AttributePredicate, Condition, OrderOperator, OrderedValue};
use serde_json::{Map, Value as Json};

const MAX_DEPTH: usize = 16;
const MAX_TERMS: usize = 128;
const MAX_ATTRIBUTE_DEPTH: usize = 64;
const MAX_STRING_BYTES: usize = 4096;

/// Decodes and validates `condition-json`.
pub fn decode_condition_json(text: &str) -> Result<Condition, String> {
    let value: Json = serde_json::from_str(text).map_err(|err| format!("invalid JSON: {err}"))?;
    let mut budget = MAX_TERMS;
    decode_condition(&value, 0, &mut budget)
}

fn expect_object<'a>(value: &'a Json, fields: &[&str]) -> Result<&'a Map<String, Json>, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "expected a JSON object".to_owned())?;
    if let Some(key) = object.keys().find(|key| !fields.contains(&key.as_str())) {
        return Err(format!("unknown field `{key}`"));
    }
    Ok(object)
}

fn required<'a>(object: &'a Map<String, Json>, field: &str) -> Result<&'a Json, String> {
    object
        .get(field)
        .ok_or_else(|| format!("missing field `{field}`"))
}

fn string<'a>(object: &'a Map<String, Json>, field: &str) -> Result<&'a str, String> {
    required(object, field)?
        .as_str()
        .ok_or_else(|| format!("`{field}` must be a string"))
}

fn nonempty_string<'a>(object: &'a Map<String, Json>, field: &str) -> Result<&'a str, String> {
    let text = string(object, field)?;
    if text.is_empty() || text.len() > MAX_STRING_BYTES {
        return Err(format!(
            "`{field}` must be 1..={MAX_STRING_BYTES} UTF-8 bytes"
        ));
    }
    Ok(text)
}

fn debit(budget: &mut usize, count: usize) -> Result<(), String> {
    *budget = budget
        .checked_sub(count)
        .ok_or_else(|| "condition exceeds the term budget".to_owned())?;
    Ok(())
}

fn decode_condition(value: &Json, depth: usize, budget: &mut usize) -> Result<Condition, String> {
    if depth > MAX_DEPTH {
        return Err("condition exceeds the maximum depth".to_owned());
    }
    debit(budget, 1)?;
    let object = value
        .as_object()
        .ok_or_else(|| "condition must be a JSON object".to_owned())?;
    let kind = object
        .get("type")
        .and_then(Json::as_str)
        .ok_or_else(|| "condition is missing string `type`".to_owned())?;
    match kind {
        "and" | "or" => {
            let object = expect_object(value, &["type", "items"])?;
            let items = required(object, "items")?
                .as_array()
                .ok_or_else(|| "`items` must be an array".to_owned())?
                .iter()
                .map(|item| decode_condition(item, depth + 1, budget))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(if kind == "and" {
                Condition::And(items)
            } else {
                Condition::Or(items)
            })
        }
        "not" => {
            let object = expect_object(value, &["type", "item"])?;
            let item = decode_condition(required(object, "item")?, depth + 1, budget)?;
            Ok(Condition::Not(Box::new(item)))
        }
        "kind" => {
            let object = expect_object(value, &["type", "name"])?;
            Ok(Condition::Kind(nonempty_string(object, "name")?.to_owned()))
        }
        "last-edited-at" => {
            let object = expect_object(value, &["type", "operator", "utc-micros"])?;
            let operator = decode_operator(nonempty_string(object, "operator")?)?;
            let utc_micros = required(object, "utc-micros")?
                .as_i64()
                .ok_or_else(|| "`utc-micros` must be an integer in i64 range".to_owned())?;
            Ok(Condition::LastEditedAt {
                operator,
                utc_micros,
            })
        }
        "attribute" => {
            let object = expect_object(value, &["type", "namespace", "key", "predicate"])?;
            let namespace = nonempty_string(object, "namespace")?.to_owned();
            let key = nonempty_string(object, "key")?.to_owned();
            let predicate = decode_predicate(required(object, "predicate")?, budget)?;
            Ok(Condition::Attribute {
                key: AttributeKey { namespace, key },
                predicate,
            })
        }
        "conflicted" => {
            expect_object(value, &["type"])?;
            Ok(Condition::Conflicted)
        }
        other => Err(format!("unknown condition type `{other}`")),
    }
}

fn decode_operator(value: &str) -> Result<OrderOperator, String> {
    match value {
        "lt" => Ok(OrderOperator::Less),
        "lte" => Ok(OrderOperator::LessOrEqual),
        "gt" => Ok(OrderOperator::Greater),
        "gte" => Ok(OrderOperator::GreaterOrEqual),
        other => Err(format!("unknown operator `{other}`")),
    }
}

fn decode_predicate(value: &Json, budget: &mut usize) -> Result<AttributePredicate, String> {
    let kind = value
        .as_object()
        .and_then(|object| object.get("type"))
        .and_then(Json::as_str)
        .ok_or_else(|| "attribute predicate is missing string `type`".to_owned())?;
    match kind {
        "exists" => {
            expect_object(value, &["type"])?;
            Ok(AttributePredicate::Exists)
        }
        "eq" => {
            let object = expect_object(value, &["type", "value"])?;
            Ok(AttributePredicate::Eq(decode_attribute(
                required(object, "value")?,
                0,
            )?))
        }
        "contains" => {
            let object = expect_object(value, &["type", "value"])?;
            Ok(AttributePredicate::Contains(decode_attribute(
                required(object, "value")?,
                0,
            )?))
        }
        "contains-any" | "contains-all" => {
            let object = expect_object(value, &["type", "values"])?;
            let values = required(object, "values")?
                .as_array()
                .ok_or_else(|| "`values` must be an array".to_owned())?;
            debit(budget, values.len())?;
            let values = values
                .iter()
                .map(|item| decode_attribute(item, 0))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(if kind == "contains-any" {
                AttributePredicate::ContainsAny(values)
            } else {
                AttributePredicate::ContainsAll(values)
            })
        }
        "compare" => {
            let object = expect_object(value, &["type", "operator", "value"])?;
            let operator = decode_operator(nonempty_string(object, "operator")?)?;
            let ordered = decode_ordered(required(object, "value")?)?;
            Ok(AttributePredicate::Compare {
                operator,
                value: ordered,
            })
        }
        other => Err(format!("unknown attribute predicate `{other}`")),
    }
}

fn decode_ordered(value: &Json) -> Result<OrderedValue, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "compare value must be an object".to_owned())?;
    let kind = object
        .get("kind")
        .and_then(Json::as_str)
        .ok_or_else(|| "compare value is missing string `kind`".to_owned())?;
    match kind {
        "number" => {
            let object = expect_object(value, &["kind", "decimal"])?;
            let decimal = nonempty_string(object, "decimal")?;
            let number: Number = decimal
                .parse()
                .map_err(|_| format!("invalid decimal number `{decimal}`"))?;
            Ok(OrderedValue::Number(number))
        }
        "string" => {
            let object = expect_object(value, &["kind", "value"])?;
            Ok(OrderedValue::String(
                required(object, "value")?
                    .as_str()
                    .ok_or_else(|| "`value` must be a string".to_owned())?
                    .to_owned(),
            ))
        }
        other => Err(format!("unknown compare value kind `{other}`")),
    }
}

fn decode_attribute(value: &Json, depth: usize) -> Result<AttributeValue, String> {
    if depth > MAX_ATTRIBUTE_DEPTH {
        return Err("attribute value exceeds the maximum depth".to_owned());
    }
    match value {
        Json::Null => Ok(AttributeValue::Null),
        Json::Bool(value) => Ok(AttributeValue::Bool(*value)),
        Json::String(value) => Ok(AttributeValue::String(value.clone())),
        Json::Number(value) => value
            .to_string()
            .parse::<Number>()
            .map(AttributeValue::Number)
            .map_err(|_| format!("invalid number `{value}`")),
        Json::Array(values) => values
            .iter()
            .map(|value| decode_attribute(value, depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(AttributeValue::Array),
        Json::Object(values) => values
            .iter()
            .map(|(key, value)| Ok((key.clone(), decode_attribute(value, depth + 1)?)))
            .collect::<Result<_, String>>()
            .map(AttributeValue::Object),
    }
}

/// Converts one JSON value into Harmion's exact `AttributeValue` shape.
pub(crate) fn attribute_from_json(value: &Json) -> Result<AttributeValue, String> {
    decode_attribute(value, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_the_documented_condition_shapes() {
        let text = r#"{
            "type": "and",
            "items": [
                {"type":"kind","name":"mote"},
                {"type":"not","item":{"type":"conflicted"}},
                {"type":"last-edited-at","operator":"gte","utc-micros":1766155539000000},
                {"type":"attribute","namespace":"capture","key":"score","predicate":{
                    "type":"compare","operator":"lt",
                    "value":{"kind":"number","decimal":"9007199254740993"}
                }},
                {"type":"attribute","namespace":"capture","key":"tags","predicate":{
                    "type":"contains-all","values":["a", 1, {"x": true}, null]
                }}
            ]
        }"#;
        let condition = decode_condition_json(text).unwrap();
        let Condition::And(items) = condition else {
            panic!("expected and");
        };
        assert_eq!(items.len(), 5);
        assert_eq!(items[0], Condition::Kind("mote".to_owned()));
        assert_eq!(
            items[2],
            Condition::LastEditedAt {
                operator: OrderOperator::GreaterOrEqual,
                utc_micros: 1766155539000000,
            }
        );
        let Condition::Attribute { predicate, .. } = &items[3] else {
            panic!("expected attribute");
        };
        let AttributePredicate::Compare {
            operator,
            value: OrderedValue::Number(number),
        } = predicate
        else {
            panic!("expected numeric comparison");
        };
        assert_eq!(*operator, OrderOperator::Less);
        assert_eq!(number.to_string(), "9007199254740993");
    }

    #[test]
    fn rejects_unknown_fields_depth_and_bad_numbers() {
        assert!(decode_condition_json(r#"{"type":"conflicted","extra":1}"#).is_err());
        assert!(decode_condition_json(r#"{"type":"kind","name":""}"#).is_err());
        assert!(
            decode_condition_json(r#"{"type":"last-edited-at","operator":"lt","utc-micros":1.5}"#)
                .is_err()
        );
        assert!(decode_condition_json(r#"{"type":"attribute","namespace":"a","key":"b","predicate":{"type":"compare","operator":"lt","value":{"kind":"number","decimal":"1.2.3"}}}"#).is_err());
        let mut nested = r#"{"type":"not","item":{}}"#.to_owned();
        for _ in 0..18 {
            nested = format!(r#"{{"type":"not","item":{nested}}}"#);
        }
        assert!(decode_condition_json(&nested).is_err());
    }

    #[test]
    fn preserves_large_condition_literals() {
        let text = r#"{"type":"attribute","namespace":"a","key":"b","predicate":{"type":"eq","value":9007199254740993}}"#;
        let Condition::Attribute { predicate, .. } = decode_condition_json(text).unwrap() else {
            panic!("expected attribute");
        };
        let AttributePredicate::Eq(AttributeValue::Number(number)) = predicate else {
            panic!("expected number");
        };
        assert_eq!(number.to_string(), "9007199254740993");
    }
}
