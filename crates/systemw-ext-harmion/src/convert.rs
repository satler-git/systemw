//! Conversions between Harmion protocol views and the runtime's
//! `harmion:content` DTOs, including per-instance read filters.

use std::collections::{BTreeMap, BTreeSet};

use harmion_client::protocol::domain::{AttributeValue, Field, Value};
use harmion_client::protocol::search::{SearchField, SearchPage};
use harmion_client::protocol::{ConflictView, ReadView, SaveResult};
use serde_json::{Map as JsonMap, Value as Json};
use systemw_runtime::{
    ContentAttribute, ContentConflictCandidate, ContentConflictView, ContentError, ContentField,
    ContentFieldCandidates, ContentReadView, ContentSaveResult, ContentSearchCoverage,
    ContentSearchItem, ContentSearchItemField, ContentSearchPage, ContentSearchSemantic,
    ContentSearchSource, ContentValue,
};

use crate::condition::attribute_from_json;
use crate::config::HarmionConfig;

/// Converts an exact Harmion attribute value to canonical JSON text.
pub fn attribute_to_json_string(value: &AttributeValue) -> Result<String, ContentError> {
    serde_json::to_string(&attribute_to_json(value)?).map_err(|_| ContentError::Unavailable)
}

/// Converts an exact Harmion attribute value into a JSON tree.
pub fn attribute_to_json(value: &AttributeValue) -> Result<Json, ContentError> {
    Ok(match value {
        AttributeValue::Null => Json::Null,
        AttributeValue::Bool(flag) => Json::Bool(*flag),
        AttributeValue::Number(number) => {
            serde_json::from_str(&number.to_string()).map_err(|_| ContentError::Unavailable)?
        }
        AttributeValue::String(text) => Json::String(text.clone()),
        AttributeValue::Array(items) => Json::Array(
            items
                .iter()
                .map(attribute_to_json)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        AttributeValue::Object(entries) => Json::Object(
            entries
                .iter()
                .map(|(key, value)| Ok((key.clone(), attribute_to_json(value)?)))
                .collect::<Result<JsonMap<_, _>, ContentError>>()?,
        ),
    })
}

/// Parses canonical JSON text into an exact Harmion attribute value.
pub fn attribute_from_json_str(text: &str) -> Result<AttributeValue, ContentError> {
    let value: Json = serde_json::from_str(text).map_err(|_| ContentError::InvalidRequest)?;
    attribute_from_json(&value).map_err(|_| ContentError::InvalidRequest)
}

/// Maps a Harmion field to the WIT-facing field representation.
pub fn field_to_dto(field: &Field) -> ContentField {
    match field {
        Field::Body => ContentField::Body,
        Field::Attribute { namespace, key } => ContentField::Attribute {
            namespace: namespace.clone(),
            key: key.clone(),
        },
        Field::Kind(name) => ContentField::Kind(name.clone()),
    }
}

/// Maps a Harmion value into the WIT-facing value representation.
pub fn value_to_dto(value: &Value) -> Result<ContentValue, ContentError> {
    Ok(match value {
        Value::Body(text) => ContentValue::Body(text.clone()),
        Value::Attribute(attribute) => {
            ContentValue::Attribute(attribute_to_json_string(attribute)?)
        }
        Value::Absent => ContentValue::Absent,
        Value::Kind(flag) => ContentValue::Kind(*flag),
    })
}

/// True when a field may be exposed under the instance's read filters.
pub fn read_field_allowed(field: &Field, config: &HarmionConfig) -> bool {
    match field {
        Field::Body => true,
        Field::Attribute { namespace, .. } => config.allows_read_namespace(namespace),
        Field::Kind(name) => match &config.read_kinds {
            None => true,
            Some(allowed) => allowed.iter().any(|entry| entry == name),
        },
    }
}

fn read_view_to_dto_inner(
    view: &ReadView,
    config: &HarmionConfig,
) -> Result<ContentReadView, ContentError> {
    let kinds: BTreeSet<String> = view.content.kinds.clone();
    if !config.allows_read_kinds(&kinds) {
        return Err(ContentError::Forbidden);
    }
    let mut attributes = Vec::new();
    for (key, value) in &view.content.attributes {
        if !config.allows_read_namespace(&key.namespace) {
            continue;
        }
        attributes.push(ContentAttribute {
            namespace: key.namespace.clone(),
            key: key.key.clone(),
            value_json: attribute_to_json_string(value)?,
        });
    }
    let conflicts = view
        .conflicts
        .iter()
        .filter(|field| read_field_allowed(field, config))
        .map(field_to_dto)
        .collect();
    Ok(ContentReadView {
        id: view.content.id.0.to_vec(),
        body: view.content.body.clone(),
        attributes,
        kinds: view.content.kinds.iter().cloned().collect(),
        edit_token: view.edit_token.as_bytes().to_vec(),
        created_at: view.created_at,
        updated_at: view.updated_at,
        body_update_id: view.body_update_id.map(|id| id.0.to_vec()),
        conflicts,
        deletion_conflict: view.deletion_conflict,
    })
}

/// Converts a read view, hiding attributes outside configured namespaces and
/// returning `Forbidden` when the content kinds are outside `read_kinds`.
pub fn read_view_to_dto(
    view: &ReadView,
    config: &HarmionConfig,
) -> Result<ContentReadView, ContentError> {
    read_view_to_dto_inner(view, config)
}

/// Converts a read view where `Forbidden` means the view must be omitted.
pub fn read_view_to_dto_optional(
    view: &ReadView,
    config: &HarmionConfig,
) -> Result<Option<ContentReadView>, ContentError> {
    match read_view_to_dto_inner(view, config) {
        Ok(view) => Ok(Some(view)),
        Err(ContentError::Forbidden) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Converts a save receipt, applying read filters to its view and conflicts.
pub fn save_result_to_dto(
    result: &SaveResult,
    config: &HarmionConfig,
) -> Result<ContentSaveResult, ContentError> {
    let conflicts = result
        .conflicts
        .iter()
        .filter(|field| read_field_allowed(field, config))
        .map(field_to_dto)
        .collect();
    let view = match &result.view {
        Some(view) => read_view_to_dto_optional(view, config)?,
        None => None,
    };
    let view_error = result.view_error.clone().or_else(|| {
        (result.view.is_some() && view.is_none())
            .then(|| "view omitted: content kinds are outside the read policy".to_owned())
    });
    Ok(ContentSaveResult {
        update_id: result.update_id.0.to_vec(),
        edit_token: result.edit_token.as_bytes().to_vec(),
        created_at: result.created_at,
        updated_at: result.updated_at,
        conflicts,
        deletion_conflict: result.deletion_conflict,
        view,
        view_error,
        conflicts_omitted: result.conflicts_omitted,
    })
}

/// Converts a conflict view, filtering candidates to readable fields.
pub fn conflict_view_to_dto(
    view: &ConflictView,
    config: &HarmionConfig,
) -> Result<ContentConflictView, ContentError> {
    let dto_view = read_view_to_dto_inner(&view.view, config)?;
    let mut candidates = Vec::new();
    for (field, entries) in &view.candidates {
        if !read_field_allowed(field, config) {
            continue;
        }
        let mut dto_candidates = Vec::new();
        for candidate in entries {
            dto_candidates.push(ContentConflictCandidate {
                value: value_to_dto(&candidate.value)?,
                versions: candidate.versions.iter().map(|id| id.0.to_vec()).collect(),
            });
        }
        candidates.push(ContentFieldCandidates {
            field: field_to_dto(field),
            candidates: dto_candidates,
        });
    }
    Ok(ContentConflictView {
        view: dto_view,
        candidates,
        deleted: view.deleted,
    })
}

/// Converts a search field to the Harmion search field, rejecting `kind`.
pub fn search_field_to_domain(field: &ContentField) -> Result<SearchField, ContentError> {
    match field {
        ContentField::Body => Ok(SearchField::Body),
        ContentField::Attribute { namespace, key } => Ok(SearchField::Attribute {
            namespace: namespace.clone(),
            key: key.clone(),
        }),
        ContentField::Kind(_) => Err(ContentError::InvalidRequest),
    }
}

/// Converts a Harmion search page into the WIT-facing page.
pub fn search_page_to_dto(page: SearchPage) -> ContentSearchPage {
    ContentSearchPage {
        items: page
            .items
            .into_iter()
            .map(|item| ContentSearchItem {
                id: item.id.0.to_vec(),
                fields: item
                    .fields
                    .into_iter()
                    .map(|field| ContentSearchItemField {
                        field: match field.field {
                            SearchField::Body => ContentField::Body,
                            SearchField::Attribute { namespace, key } => {
                                ContentField::Attribute { namespace, key }
                            }
                        },
                        matched: field.matched,
                        excerpt: field.excerpt,
                    })
                    .collect(),
            })
            .collect(),
        next: page.next.map(|cursor| cursor.0.to_vec()),
        source: match page.source {
            harmion_client::protocol::search::SearchSource::Node => ContentSearchSource::Node,
        },
        coverage: match page.coverage {
            harmion_client::protocol::search::SearchCoverage::All => ContentSearchCoverage::All,
        },
        semantic: match page.semantic {
            harmion_client::protocol::search::SearchSemanticState::Unavailable => {
                ContentSearchSemantic::Unavailable
            }
            harmion_client::protocol::search::SearchSemanticState::Building => {
                ContentSearchSemantic::Building
            }
            harmion_client::protocol::search::SearchSemanticState::Ready => {
                ContentSearchSemantic::Ready
            }
        },
    }
}

/// Builds a `BTreeMap` from WIT field entries, rejecting duplicates.
pub fn collect_field_map<T>(
    entries: impl IntoIterator<Item = (Field, T)>,
) -> Result<BTreeMap<Field, T>, ContentError> {
    let mut map = BTreeMap::new();
    for (field, value) in entries {
        if map.insert(field, value).is_some() {
            return Err(ContentError::InvalidRequest);
        }
    }
    Ok(map)
}

/// Maps a WIT field to a Harmion field.
pub fn field_from_dto(field: ContentField) -> Field {
    match field {
        ContentField::Body => Field::Body,
        ContentField::Attribute { namespace, key } => Field::Attribute { namespace, key },
        ContentField::Kind(name) => Field::Kind(name),
    }
}

/// Maps a WIT value to a Harmion value.
pub fn value_from_dto(value: ContentValue) -> Result<Value, ContentError> {
    match value {
        ContentValue::Body(text) => Ok(Value::Body(text)),
        ContentValue::Attribute(json) => Ok(Value::Attribute(attribute_from_json_str(&json)?)),
        ContentValue::Absent => Ok(Value::Absent),
        ContentValue::Kind(flag) => Ok(Value::Kind(flag)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use harmion_client::protocol::EditToken;
    use harmion_client::protocol::domain::{
        AttributeKey, AttributeValue, Content, ContentId, Number, UpdateId,
    };
    use std::collections::BTreeSet;

    #[test]
    fn attribute_json_preserves_exact_numbers_and_structure() {
        let value = AttributeValue::Object(BTreeMap::from([
            (
                "n".to_owned(),
                AttributeValue::Number("9007199254740993".parse::<Number>().unwrap()),
            ),
            (
                "arr".to_owned(),
                AttributeValue::Array(vec![AttributeValue::Null, AttributeValue::Bool(true)]),
            ),
        ]));
        let json = attribute_to_json_string(&value).unwrap();
        assert!(json.contains("9007199254740993"));
        assert_eq!(attribute_from_json_str(&json).unwrap(), value);
    }

    #[test]
    fn read_filter_hides_attributes_and_rejects_disallowed_kinds() {
        use harmion_client::protocol::ReadView;
        let view = ReadView {
            content: Content {
                id: ContentId([1; 32]),
                body: "hello".to_owned(),
                attributes: BTreeMap::from([
                    (
                        AttributeKey {
                            namespace: "public".to_owned(),
                            key: "title".to_owned(),
                        },
                        AttributeValue::String("shown".to_owned()),
                    ),
                    (
                        AttributeKey {
                            namespace: "secret".to_owned(),
                            key: "token".to_owned(),
                        },
                        AttributeValue::String("hidden".to_owned()),
                    ),
                ]),
                kinds: BTreeSet::from(["mote".to_owned()]),
            },
            edit_token: EditToken::from([2; 32]),
            created_at: 10,
            updated_at: 20,
            body_update_id: Some(UpdateId([3; 32])),
            conflicts: BTreeSet::from([
                Field::Attribute {
                    namespace: "public".to_owned(),
                    key: "title".to_owned(),
                },
                Field::Attribute {
                    namespace: "secret".to_owned(),
                    key: "token".to_owned(),
                },
                Field::Kind("mote".to_owned()),
                Field::Kind("hidden".to_owned()),
            ]),
            deletion_conflict: false,
        };
        let config =
            HarmionConfig::parse("read_kinds = [\"mote\"]\nread_namespaces = [\"public\"]\n")
                .unwrap();
        let dto = read_view_to_dto(&view, &config).unwrap();
        assert_eq!(dto.attributes.len(), 1);
        assert_eq!(dto.attributes[0].namespace, "public");
        assert_eq!(dto.conflicts.len(), 2);
        assert!(
            dto.conflicts
                .contains(&ContentField::Kind("mote".to_owned()))
        );
        assert!(
            !dto.conflicts
                .contains(&ContentField::Kind("hidden".to_owned()))
        );
        assert_eq!(dto.edit_token, vec![2; 32]);
        assert_eq!(dto.body_update_id, Some(vec![3; 32]));

        let mut hidden = view;
        hidden.content.kinds = BTreeSet::from(["hidden".to_owned()]);
        assert_eq!(
            read_view_to_dto(&hidden, &config),
            Err(ContentError::Forbidden)
        );
    }
}
