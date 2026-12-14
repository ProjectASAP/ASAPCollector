//! What a collector can run, in ASAPPlanner's vocabulary: the JSON
//! `asap-collector --print-capabilities` prints and a control plane reads
//! to decide which nodes of an installed plan run on the collector.
//!
//! - `executor`: the planner's `DeploymentCapabilities` with its own serde,
//!   except that each `supported_summaries` entry is the planner's
//!   `SupportedSummary` wrapped as `{"summary", "input", "parameters"}`
//!   ([`CollectorSummary`]): the sketches a collector view builds.
//! - `predicate_ops`: the label comparisons a collector view's `Scan` and
//!   `Filter` predicates may use.
//! - `exact_accumulators`: the exact accumulators a collector view builds;
//!   a control plane places an exact accumulator view on the collector only
//!   if its kind is listed (absent: none).
//! - `operators`: the planner `OperatorKind`s the collector runs, with only
//!   their own limits.
//! - `placement`: how series are partitioned across collector instances.
//! - `window_close_delay_ms`: the longest time after a tumbling window's
//!   end before the collector emits it.

use std::collections::BTreeMap;

use asap_types::deployment_capabilities::{
    CandidateDescription, DeploymentCapabilities, ExclusionSource, SupportedSummary,
};
use asap_types::ir::operator::OperatorKind;
use asap_types::ir::scalar::CompareOpKind;
use asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode;
use asap_types::stages::PhysicalProperties;
use asap_types::summary_type::ExactKind;
use serde::{Deserialize, Serialize, Serializer};

/// The version of this format; a reader refuses one it does not know.
pub const CAPABILITIES_VERSION: u32 = 3;

/// What `asap-collector --print-capabilities` prints.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorCapabilities {
    /// [`CAPABILITIES_VERSION`].
    pub capabilities_version: u32,
    /// The planner's executor capabilities, with the collector's sketch
    /// entries.
    pub executor: ExecutorCapabilities,
    /// Comparisons of a label column with a `Utf8` literal, for every
    /// operator that takes a predicate.
    pub predicate_ops: Vec<CompareOpKind>,
    /// The exact accumulators a collector view builds, by `ExactKind`'s
    /// serde names. Absent: none.
    #[serde(default)]
    pub exact_accumulators: Vec<ExactKind>,
    /// The operators the collector runs.
    pub operators: Vec<OperatorCapability>,
    /// How series are partitioned across collector instances.
    pub placement: Placement,
    /// The longest time after a window's end before it is emitted.
    pub window_close_delay_ms: u64,
}

impl CollectorCapabilities {
    /// The capability of `executor` that rules out `node` in the planner's
    /// reading: the source of the first of its exclusions
    /// (`DeploymentCapabilities::exclusions`) that matches the node's
    /// operator, θ, timing and lifetime. `None` when none does, e.g. for
    /// an ingestion-time exact `Sum` chain.
    pub fn exclusion_of(&self, node: &PhysicalASAPDAGNode) -> Option<ExclusionSource> {
        let candidate = CandidateDescription {
            operator: &node.payload,
            parameters: node.parameters.as_ref(),
            physical_properties: PhysicalProperties::new(node.output_state.timing, node.lifetime)
                .ok()?,
            read_summary_type: None,
        };
        self.executor
            .deployment_capabilities()
            .exclusions()
            .into_iter()
            .find(|excluded| excluded.exclusion.matches(&candidate))
            .map(|excluded| excluded.source)
    }
}

/// `executor`: `DeploymentCapabilities` with its planner serde, except that
/// `supported_summaries` holds [`CollectorSummary`] entries. JSON:
/// `supported_summaries` first, then `rest`'s other fields as the planner
/// serializes them.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutorCapabilities {
    /// One entry per sketch the collector builds.
    pub supported_summaries: Vec<CollectorSummary>,
    /// Every other field; its own `supported_summaries` is `None`.
    pub rest: DeploymentCapabilities,
}

impl ExecutorCapabilities {
    /// The planner's `DeploymentCapabilities` these state: `rest` with the
    /// entries' `summary` fields as its `supported_summaries`.
    pub fn deployment_capabilities(&self) -> DeploymentCapabilities {
        DeploymentCapabilities {
            supported_summaries: Some(
                self.supported_summaries
                    .iter()
                    .map(|entry| entry.summary.clone())
                    .collect(),
            ),
            ..self.rest.clone()
        }
    }
}

impl Serialize for ExecutorCapabilities {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap};
        let serde_json::Value::Object(rest) =
            serde_json::to_value(&self.rest).map_err(S::Error::custom)?
        else {
            return Err(S::Error::custom("DeploymentCapabilities is not an object"));
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("supported_summaries", &self.supported_summaries)?;
        for (key, value) in rest.iter().filter(|(k, _)| *k != "supported_summaries") {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

/// By hand, not `#[serde(flatten)]`: `DeploymentCapabilities` denies
/// unknown fields, which a flattened struct cannot.
impl<'de> Deserialize<'de> for ExecutorCapabilities {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let mut fields = serde_json::Map::deserialize(deserializer)?;
        let summaries = fields
            .remove("supported_summaries")
            .ok_or_else(|| D::Error::missing_field("supported_summaries"))?;
        Ok(Self {
            supported_summaries: serde_json::from_value(summaries).map_err(D::Error::custom)?,
            rest: serde_json::from_value(serde_json::Value::Object(fields))
                .map_err(D::Error::custom)?,
        })
    }
}

/// An entry of `executor.supported_summaries`: the planner's
/// `SupportedSummary` plus what only the collector states.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorSummary {
    /// The sketch and the readouts the collector answers from it.
    pub summary: SupportedSummary,
    /// What the sketch reads from a sample.
    pub input: SummaryInputKind,
    /// Each size parameter, by its `SketchParams` field name, with the
    /// values the collector accepts.
    pub parameters: BTreeMap<String, ParameterRange>,
}

/// What a summary reads from a sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SummaryInputKind {
    /// The sample value: `{"item": null, "weight": {"Column": "SampleValue"}}`.
    Value,
    /// One label's value, as the item.
    Label,
}

/// The bounds a parameter must meet; `None` leaves that side open. JSON:
/// the bounds that are set, whole ones as integers, e.g. `{"gt": 0, "lt": 1}`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParameterRange {
    /// Exclusive lower bound.
    pub gt: Option<f64>,
    /// Inclusive lower bound.
    pub ge: Option<f64>,
    /// Exclusive upper bound.
    pub lt: Option<f64>,
    /// Inclusive upper bound.
    pub le: Option<f64>,
}

impl ParameterRange {
    /// Whether `v` meets every bound; NaN meets none.
    pub fn contains(&self, v: f64) -> bool {
        self.gt.is_none_or(|b| v > b)
            && self.ge.is_none_or(|b| v >= b)
            && self.lt.is_none_or(|b| v < b)
            && self.le.is_none_or(|b| v <= b)
    }
}

impl Serialize for ParameterRange {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let bounds = [
            ("gt", self.gt),
            ("ge", self.ge),
            ("lt", self.lt),
            ("le", self.le),
        ];
        let mut map = serializer.serialize_map(None)?;
        for (name, bound) in bounds {
            match bound {
                // Whole bounds print as integers (`1`, not `1.0`).
                Some(b) if b.fract() == 0.0 && b.abs() < 2f64.powi(53) => {
                    map.serialize_entry(name, &(b as i64))?
                }
                Some(b) => map.serialize_entry(name, &b)?,
                None => {}
            }
        }
        map.end()
    }
}

/// One operator the collector runs, with the limits of that operator only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorCapability {
    /// The planner's name of the operator.
    pub kind: OperatorKind,
    /// `Scan`: the `Source` variants it reads, e.g. `TimeSeries`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<String>,
    /// A summary build: the `Reduction` variants it runs, e.g. `PerEntity`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reductions: Vec<String>,
}

/// How series are partitioned across collector instances.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    /// What all samples reaching one instance share.
    pub partitioned_by: PartitionedBy,
}

/// What all samples reaching one collector instance share.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionedBy {
    /// `"series"`: all samples of one series reach one instance.
    Series,
    /// `{"labels": [..]}`: all series with equal values of these labels do.
    Labels(Vec<String>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::deployment_capabilities::CounterSemanticsSupport;
    use asap_types::summary_type::SketchAlgorithm;

    fn example() -> CollectorCapabilities {
        CollectorCapabilities {
            capabilities_version: CAPABILITIES_VERSION,
            executor: ExecutorCapabilities {
                supported_summaries: vec![CollectorSummary {
                    summary: SupportedSummary {
                        summary_type: SketchAlgorithm::DDSketch,
                        readouts: Vec::new(),
                    },
                    input: SummaryInputKind::Value,
                    parameters: BTreeMap::from([(
                        "alpha".to_string(),
                        ParameterRange {
                            gt: Some(0.0),
                            lt: Some(1.0),
                            ..Default::default()
                        },
                    )]),
                }],
                rest: DeploymentCapabilities {
                    supported_summaries: None,
                    counter_semantics: CounterSemanticsSupport {
                        reset_handling: false,
                        extrapolation: false,
                    },
                    ..Default::default()
                },
            },
            predicate_ops: vec![CompareOpKind::Eq, CompareOpKind::Ne],
            exact_accumulators: vec![ExactKind::Sum],
            operators: vec![OperatorCapability {
                kind: OperatorKind::Scan,
                sources: vec!["TimeSeries".into()],
                reductions: Vec::new(),
            }],
            placement: Placement {
                partitioned_by: PartitionedBy::Series,
            },
            window_close_delay_ms: 6000,
        }
    }

    /// The printed JSON reads back into the same value, and `executor`
    /// prints `supported_summaries` first and whole bounds as integers.
    #[test]
    fn capabilities_round_trip_through_json() {
        let capabilities = example();
        let json = serde_json::to_string(&capabilities).unwrap();
        assert!(
            json.contains(r#""executor":{"supported_summaries":[{"#),
            "{json}"
        );
        assert!(json.contains(r#""alpha":{"gt":0,"lt":1}"#), "{json}");
        let read: CollectorCapabilities = serde_json::from_str(&json).unwrap();
        assert_eq!(read, capabilities);
    }

    /// A file without `exact_accumulators` places no exact accumulator;
    /// an unknown field is refused, in `executor` too.
    #[test]
    fn missing_exact_accumulators_is_none_and_unknown_fields_are_refused() {
        let mut json = serde_json::to_value(example()).unwrap();
        json.as_object_mut().unwrap().remove("exact_accumulators");
        let read: CollectorCapabilities = serde_json::from_value(json.clone()).unwrap();
        assert!(read.exact_accumulators.is_empty());
        let mut unknown = json.clone();
        unknown["surprise"] = 1.into();
        assert!(serde_json::from_value::<CollectorCapabilities>(unknown).is_err());
        json["executor"]["surprise"] = 1.into();
        assert!(serde_json::from_value::<CollectorCapabilities>(json).is_err());
    }

    /// `executor`'s planner reading lists its entries' summaries.
    #[test]
    fn deployment_capabilities_list_the_entries_summaries() {
        let deployment = example().executor.deployment_capabilities();
        assert_eq!(deployment.supported_summaries.unwrap().len(), 1);
    }
}
