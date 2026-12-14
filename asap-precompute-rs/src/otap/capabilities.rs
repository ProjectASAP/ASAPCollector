//! What the collector can run, in ASAPPlanner's vocabulary: the JSON
//! `asap-collector --print-capabilities` prints, in the format of
//! `asap_collector_contract::capabilities`. A control plane reads it to
//! decide which nodes of an installed plan run on the collector.
//!
//! Each capability is stated once:
//!
//! - `executor`: ASAPPlanner's `DeploymentCapabilities` with its own serde,
//!   except that each `supported_summaries` entry is the planner's
//!   `SupportedSummary` wrapped as `{"summary", "input", "parameters"}`. The
//!   sketches are those a collector view builds: the rows of the
//!   processor's dispatch table ([`SKETCH_TYPES`]) over the sample value
//!   (DDSketch and KLL), with their input kind and parameter ranges. The
//!   hand-configured `asap_sketches` processor builds more (HLL, Count
//!   Sketch, Count-Min), but a view of one of those would make the
//!   collector refuse the whole `collector-views.json`. It is read with the
//!   planner's semantics in full: `supported_summaries` lists sketches only,
//!   and every exact accumulator family is supported unless an exclusion
//!   the fields expand into (`DeploymentCapabilities::exclusions`) rules it
//!   out. The collector builds `Sum`, `Count`, `Min` and `Max` per series
//!   and window over the sample value; `counter_semantics` (no reset
//!   handling, no extrapolation) rules out the order-sensitive `Counter`
//!   and `IRate` states ([`CollectorCapabilities::exclusion_of`]).
//! - `exact_accumulators`: the exact accumulators a collector view builds
//!   (`Sum`, `Count`, `Min`, `Max`), by `asap-types`' `ExactKind` names. A
//!   control plane places an exact accumulator view on the collector only
//!   if its kind is listed here.
//! - `predicate_ops`: the label comparisons the runtime's matchers
//!   ([`MatchOp`], `PrecomputeConfig::matchers`) evaluate, for every
//!   operator that takes a predicate. The processor's own config sets no
//!   matchers; the views a control plane assigns to the collector do.
//! - `operators`: the planner `OperatorKind`s the collector runs, with only
//!   their own limits.
//! - `placement`: every sample of a series reaches one collector instance.
//! - `window_close_delay_ms`: the longest time after a tumbling window's
//!   end before the processor emits it.

use std::time::Duration;

use asap_collector_contract::capabilities::{
    CollectorCapabilities, CollectorSummary, ExecutorCapabilities, OperatorCapability,
    PartitionedBy, Placement, SummaryInputKind, CAPABILITIES_VERSION,
};
use asap_types::deployment_capabilities::{
    CounterSemanticsSupport, DeploymentCapabilities, SupportedSummary,
};
use asap_types::ir::operator::{OperatorKind, Reduction, Source};
use asap_types::ir::scalar::CompareOpKind;
use asap_types::summary_type::ExactKind;
use serde::Serialize;

use super::config::{PluginConfig, SKETCH_TYPES};
use crate::matchers::MatchOp;

/// The planner's comparison for one of the runtime's matchers.
fn compare_op(op: MatchOp) -> CompareOpKind {
    match op {
        MatchOp::Equal => CompareOpKind::Eq,
        MatchOp::NotEqual => CompareOpKind::Ne,
    }
}

/// The serde name of `value`'s enum variant, e.g. `TimeSeries` for
/// `Source::TimeSeries { .. }`, so the printed names are the planner's.
pub(crate) fn variant_name<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value).expect("a planner enum serializes") {
        serde_json::Value::String(name) => name,
        serde_json::Value::Object(map) if map.len() == 1 => map.keys().next().unwrap().clone(),
        other => panic!("not an enum variant: {other}"),
    }
}

/// The longest time after a tumbling window's end before the processor
/// emits it: the idle-close grace plus the longest tumbling-window timer
/// period (a timer tick closes the windows of idle series).
fn window_close_delay() -> Duration {
    let longest_window = PluginConfig {
        window_size: Duration::MAX,
        ..Default::default()
    };
    super::processor::IDLE_CLOSE_GRACE + super::processor::timer_period(&longest_window)
}

/// The collector's capabilities.
pub fn collector_capabilities() -> CollectorCapabilities {
    // A collector view builds a sketch over the sample value only
    // (`planner_views` refuses a label-input chain).
    let supported_summaries = SKETCH_TYPES
        .iter()
        .filter(|spec| spec.input == SummaryInputKind::Value)
        .map(|spec| CollectorSummary {
            summary: SupportedSummary {
                summary_type: spec.algorithm,
                // The collector reads no value from a sketch yet.
                readouts: Vec::new(),
            },
            input: spec.input,
            parameters: spec
                .parameters
                .iter()
                .map(|parameter| (parameter.name.to_string(), parameter.range))
                .collect(),
        })
        .collect();
    let rest = DeploymentCapabilities {
        supported_summaries: None,
        // Raw samples pass through; none is kept.
        raw_data_retained: false,
        query_time_results_retained: false,
        // No counter functions.
        counter_semantics: CounterSemanticsSupport {
            reset_handling: false,
            extrapolation: false,
        },
        ..Default::default()
    };
    let per_entity: Reduction = Reduction::PerEntity;
    CollectorCapabilities {
        capabilities_version: CAPABILITIES_VERSION,
        executor: ExecutorCapabilities {
            supported_summaries,
            rest,
        },
        // Every `MatchOp`; a new variant fails to compile in `compare_op`.
        predicate_ops: [MatchOp::Equal, MatchOp::NotEqual]
            .into_iter()
            .map(compare_op)
            .collect(),
        exact_accumulators: vec![
            ExactKind::Sum,
            ExactKind::Count,
            ExactKind::Min,
            ExactKind::Max,
        ],
        operators: vec![
            OperatorCapability {
                kind: OperatorKind::Scan,
                sources: vec![variant_name(&Source::TimeSeries {
                    metric: String::new(),
                })],
                reductions: Vec::new(),
            },
            OperatorCapability {
                kind: OperatorKind::Filter,
                sources: Vec::new(),
                reductions: Vec::new(),
            },
            // The processor's tumbling windows, one state per series.
            OperatorCapability {
                kind: OperatorKind::SummaryTumblingWindowChain,
                sources: Vec::new(),
                reductions: vec![variant_name(&per_entity)],
            },
        ],
        placement: Placement {
            partitioned_by: PartitionedBy::Series,
        },
        window_close_delay_ms: window_close_delay().as_millis() as u64,
    }
}

/// The JSON `--print-capabilities` prints.
pub fn capabilities_json() -> String {
    serde_json::to_string_pretty(&collector_capabilities()).expect("capabilities serialize")
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::deployment_capabilities::ExclusionSource;
    use asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode;

    /// The printed JSON, byte for byte.
    #[test]
    fn printed_json_matches_golden() {
        let golden = include_str!("../../tests/golden/capabilities.json");
        assert_eq!(capabilities_json(), golden.trim_end());
    }

    /// `executor.supported_summaries` lists exactly the sketches a
    /// collector view builds (DDSketch and KLL, over the sample value), each
    /// once under its planner name: a control plane that assigns a view of
    /// any other sketch makes the collector refuse the whole
    /// `collector-views.json`.
    #[test]
    fn supported_summaries_are_the_sketches_views_build() {
        let json: serde_json::Value = serde_json::from_str(&capabilities_json()).unwrap();
        let entries = json["executor"]["supported_summaries"].as_array().unwrap();
        let names: Vec<&str> = entries
            .iter()
            .map(|e| e["summary"]["summary_type"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["DDSketch", "KLL"]);
        for entry in entries {
            assert_eq!(entry["input"], "value");
        }
    }

    /// `exact_accumulators` names the exact accumulators a collector view
    /// builds, by `asap-types`' `ExactKind` serde names.
    #[test]
    fn exact_accumulators_are_listed_by_their_planner_names() {
        let json: serde_json::Value = serde_json::from_str(&capabilities_json()).unwrap();
        assert_eq!(json["capabilities_version"], 3);
        assert_eq!(
            json["exact_accumulators"],
            serde_json::json!(["Sum", "Count", "Min", "Max"])
        );
    }

    /// The KLL `k` bound is the planner's (both are `asap_sketchlib`'s cap).
    #[test]
    fn kll_k_bound_is_the_planners() {
        let json: serde_json::Value = serde_json::from_str(&capabilities_json()).unwrap();
        let kll = &json["executor"]["supported_summaries"][1];
        assert_eq!(kll["summary"]["summary_type"], "KLL");
        assert_eq!(
            kll["parameters"]["k"]["le"],
            asap_types::summary_type::KLL_MAX_K
        );
    }

    /// The printed JSON reads back into the contract's type as the value
    /// it was printed from.
    #[test]
    fn output_reads_back_into_the_contract_type() {
        let loaded: CollectorCapabilities = serde_json::from_str(&capabilities_json()).unwrap();
        assert_eq!(loaded, collector_capabilities());
        assert_eq!(loaded.window_close_delay_ms, 6000);
    }

    /// The printed `executor`, read as the planner reads it, supports the
    /// exact `Sum`, `Count`, `Min` and `Max` families (no exclusion rules
    /// any of them out) and excludes the order-sensitive `Counter` and
    /// `IRate` ones.
    #[test]
    fn exact_accumulators_are_in_the_printed_capabilities() {
        use asap_types::summary_type::{ExactKind, SummaryFamily};
        let json: serde_json::Value = serde_json::from_str(&capabilities_json()).unwrap();
        let mut executor = json["executor"].clone();
        executor["supported_summaries"] = serde_json::Value::Null;
        let parsed: DeploymentCapabilities = serde_json::from_value(executor).unwrap();
        let excluded: Vec<SummaryFamily> = parsed
            .exclusions()
            .iter()
            .filter_map(|excluded| excluded.exclusion.family_excluded_outright())
            .collect();
        for kind in [
            ExactKind::Sum,
            ExactKind::Count,
            ExactKind::Min,
            ExactKind::Max,
        ] {
            assert!(!excluded.contains(&SummaryFamily::Exact(kind)), "{kind:?}");
        }
        for kind in [ExactKind::Counter, ExactKind::IRate] {
            assert!(excluded.contains(&SummaryFamily::Exact(kind)), "{kind:?}");
        }
    }

    /// The exact fixture's chains (ingestion-time `Sum`, `Count`, `Min` and
    /// `Max` per series) match no exclusion; the same chain of a `Counter`
    /// matches `counter_semantics`'.
    #[test]
    fn exact_chains_match_no_exclusion_but_a_counters_does() {
        use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
        #[derive(serde::Deserialize)]
        struct File {
            dag: PhysicalASAPDAG,
        }
        let file: File = serde_json::from_str(include_str!(
            "../../tests/fixtures/collector-views/exact/collector-views.json"
        ))
        .unwrap();
        let capabilities = collector_capabilities();
        let chains: Vec<&PhysicalASAPDAGNode> = file
            .dag
            .nodes
            .iter()
            .filter(|node| {
                OperatorKind::of(&node.payload) == OperatorKind::SummaryTumblingWindowChain
            })
            .collect();
        assert_eq!(chains.len(), 4);
        for chain in &chains {
            assert_eq!(capabilities.exclusion_of(chain), None, "node {}", chain.id);
        }
        let mut counter = serde_json::to_value(chains[0]).unwrap();
        counter["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
            serde_json::json!({"ExactAggregate": ["Counter", "Counter"]});
        let counter: PhysicalASAPDAGNode = serde_json::from_value(counter).unwrap();
        assert_eq!(
            capabilities.exclusion_of(&counter),
            Some(ExclusionSource::CounterResetsNotHandled)
        );
    }

    /// `executor`, with each entry replaced by its `summary`, is the
    /// planner's `DeploymentCapabilities` (its serde denies unknown fields).
    #[test]
    fn executor_deserializes_into_deployment_capabilities() {
        let json: serde_json::Value = serde_json::from_str(&capabilities_json()).unwrap();
        let mut executor = json["executor"].clone();
        let summaries: Vec<serde_json::Value> = executor["supported_summaries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["summary"].clone())
            .collect();
        executor["supported_summaries"] = summaries.into();
        let parsed: DeploymentCapabilities = serde_json::from_value(executor).unwrap();
        assert_eq!(
            parsed,
            collector_capabilities().executor.deployment_capabilities()
        );
        assert_eq!(parsed.supported_summaries.unwrap().len(), 2);
        assert!(!parsed.raw_data_retained);
    }
}
