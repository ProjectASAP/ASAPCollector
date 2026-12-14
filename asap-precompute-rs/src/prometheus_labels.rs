//! A series' Prometheus labels from its OTLP attributes, as Prometheus' OTLP
//! receiver translates them by default, and as ASAPQuery-backend does for
//! the raw samples it ingests (its OTLP adapter's `series_labels` and
//! `label_name`). A collector view's label predicates and its series
//! identity use these labels, so a view built on the collector selects and
//! keys the same series as the backend's raw path.
//!
//! - A point attribute is a label under its escaped name ([`label_name`]:
//!   `http.method` is `http_method`). Attributes whose names escape to one
//!   label are joined with `;`, in the order of their names; an empty value
//!   is no label.
//! - Resource attributes are not labels, except: `service.name` gives `job`
//!   (`<service.namespace>/<service.name>` when the namespace is set) and
//!   `service.instance.id` gives `instance`, over any point attribute of
//!   that name; and each resource attribute named in
//!   `promote_resource_attributes` is a label where no point attribute gave
//!   it. An empty value is no label.
//!
//! `tests/golden/otlp-prometheus-labels.json` pins these rules; the backend
//! tests the same table.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

use crate::observation::KeyValue;

/// The labels from the point `attributes`: each attribute under its
/// escaped name, joined and emptied as the module doc says. Sorted by name.
/// The resource-derived labels are not included ([`series_labels`] adds
/// them).
pub fn point_labels(attributes: &[KeyValue]) -> Vec<KeyValue> {
    let mut sorted: Vec<&KeyValue> = attributes.iter().collect();
    sorted.sort_by(|a, b| a.key.cmp(&b.key));
    let mut labels: BTreeMap<String, String> = BTreeMap::new();
    for kv in sorted {
        let Some(label) = label_name(&kv.key) else {
            continue;
        };
        match labels.entry(label.into_owned()) {
            Entry::Occupied(mut joined) => {
                joined.get_mut().push(';');
                joined.get_mut().push_str(&kv.value);
            }
            Entry::Vacant(_) if kv.value.is_empty() => {}
            Entry::Vacant(entry) => {
                entry.insert(kv.value.clone());
            }
        }
    }
    labels
        .into_iter()
        .map(|(key, value)| KeyValue { key, value })
        .collect()
}

/// A series' full label set (without `__name__`): [`point_labels`], then
/// the promoted resource attributes where no point attribute gave the
/// label, then `job` and `instance` from the resource. Sorted by name.
pub fn series_labels(
    resource: &[KeyValue],
    attributes: &[KeyValue],
    promote_resource_attributes: &[String],
) -> Vec<KeyValue> {
    let mut name = None;
    let mut namespace = None;
    let mut instance = None;
    let mut promoted: BTreeMap<String, &str> = BTreeMap::new();
    for kv in resource {
        match kv.key.as_str() {
            "service.name" => name = Some(kv.value.as_str()),
            "service.namespace" => namespace = Some(kv.value.as_str()),
            "service.instance.id" => instance = Some(kv.value.as_str()),
            _ => {}
        }
        if !kv.value.is_empty() && promote_resource_attributes.iter().any(|p| *p == kv.key) {
            if let Some(label) = label_name(&kv.key) {
                promoted.insert(label.into_owned(), &kv.value);
            }
        }
    }
    let job = name
        .map(|name| match namespace {
            Some(namespace) => format!("{namespace}/{name}"),
            None => name.to_string(),
        })
        .filter(|job| !job.is_empty());
    let instance = instance.filter(|i| !i.is_empty());

    let mut labels: BTreeMap<String, String> = point_labels(attributes)
        .into_iter()
        .map(|kv| (kv.key, kv.value))
        .collect();
    for (label, value) in promoted {
        labels.entry(label).or_insert_with(|| value.to_string());
    }
    if let Some(job) = job {
        labels.insert("job".to_string(), job);
    }
    if let Some(instance) = instance {
        labels.insert("instance".to_string(), instance.to_string());
    }
    labels
        .into_iter()
        .map(|(key, value)| KeyValue { key, value })
        .collect()
}

/// An OTLP attribute name as a Prometheus label name, as Prometheus' OTLP
/// receiver escapes it by default (`otlptranslator.LabelNamer` with UTF-8
/// names off, `label_name_underscore_sanitization: true` and
/// `label_name_preserve_multiple_underscores: true`): each character other
/// than an ASCII letter or digit becomes `_`; then a name that starts with
/// a digit gets `key_` before it, and one that starts with a single `_`
/// gets `key`. `None` for a name Prometheus refuses: empty, or only
/// underscores once escaped.
pub fn label_name(name: &str) -> Option<Cow<'_, str>> {
    let first = *name.as_bytes().first()?;
    let valid = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let label = if name.chars().all(valid) && !first.is_ascii_digit() && !single_underscore(name) {
        Cow::Borrowed(name)
    } else {
        let escaped: String = name
            .chars()
            .map(|c| if valid(c) { c } else { '_' })
            .collect();
        if escaped.as_bytes()[0].is_ascii_digit() {
            Cow::Owned(format!("key_{escaped}"))
        } else if single_underscore(&escaped) {
            Cow::Owned(format!("key{escaped}"))
        } else {
            Cow::Owned(escaped)
        }
    };
    (!label.bytes().all(|b| b == b'_')).then_some(label)
}

fn single_underscore(name: &str) -> bool {
    name.starts_with('_') && !name.starts_with("__")
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOLDEN: &str = include_str!("../tests/golden/otlp-prometheus-labels.json");

    #[derive(serde::Deserialize)]
    struct Table {
        cases: Vec<Case>,
    }

    #[derive(serde::Deserialize)]
    struct Case {
        name: String,
        #[serde(default)]
        promote_resource_attributes: Vec<String>,
        resource: Vec<(String, String)>,
        attributes: Vec<(String, String)>,
        labels: Vec<(String, String)>,
    }

    fn kvs(pairs: &[(String, String)]) -> Vec<KeyValue> {
        pairs.iter().map(|(k, v)| KeyValue::new(k, v)).collect()
    }

    /// Every case of the table shared with the backend.
    #[test]
    fn series_labels_match_the_shared_golden_table() {
        let table: Table = serde_json::from_str(GOLDEN).unwrap();
        assert!(table.cases.len() > 10);
        for case in table.cases {
            let labels = series_labels(
                &kvs(&case.resource),
                &kvs(&case.attributes),
                &case.promote_resource_attributes,
            );
            let labels: Vec<(String, String)> =
                labels.into_iter().map(|kv| (kv.key, kv.value)).collect();
            assert_eq!(labels, case.labels, "{}", case.name);
        }
    }

    /// Translating translated labels changes nothing, so the backend reads
    /// the labels a collector state carries as the collector keyed them.
    #[test]
    fn translation_is_idempotent() {
        let table: Table = serde_json::from_str(GOLDEN).unwrap();
        for case in table.cases {
            let once = series_labels(
                &kvs(&case.resource),
                &kvs(&case.attributes),
                &case.promote_resource_attributes,
            );
            assert_eq!(point_labels(&once), once, "{}", case.name);
        }
    }
}
