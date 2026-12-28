//! Loads the control plane's `collector-views.json`
//! ([`asap_collector_contract::views_file::CollectorViewsFile`], the collector sub-DAG
//! of an installed plan in ASAPQuery's `asap-types` serde) and checks it against
//! [`super::capabilities::collector_capabilities`], naming the node and
//! field that fails. Each root must be a `SummaryTumblingWindowChain`
//! reading a `TimeSeries` `Scan` through label `Filter`s only.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use asap_sketchlib::SketchAlgorithm;
use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::OperatorKind;
use asap_types::ir::scalar::{ColumnRef, CompareOpKind, ScalarValue};
use asap_types::ir::schema::{DataType, FieldDataType, Schema};
use asap_types::ir::{ASAPOp, ExprSemantics, NonASAPOp, Operator, Predicate, ScalarExpr};
use asap_types::plan::materialized_view::ViewRetention;
use asap_types::plan::physical_asap_dag::{
    PhysicalASAPDAG, PhysicalASAPDAGNode, PhysicalASAPNodeId,
};
use asap_types::summary_type::{
    parameter_list, ExactKind, SketchParams, SummaryFamily, SummaryInputExpr, SummaryUpdate,
};
use serde::Deserialize;

use super::capabilities::{collector_capabilities, variant_name};
use super::config::{SketchTypeSpec, SKETCH_TYPES};
use crate::envelope::ViewIdentity;
use asap_collector_contract::metadata::view_metric_name;
use asap_collector_contract::view_match::ViewMatchKey;
use asap_collector_contract::views_file::{CollectorViewsFile, CollectorViewsFileError};
use asap_types::deployment_capabilities::source::{
    OperatorCapability, ReductionKind, ScanSourceKind, SourceCapabilities, SummaryInputKind,
};

/// The plan wire version of the `asap-types` this crate pins (`Cargo.toml`):
/// a collector-views file written with another is refused.
pub use asap_types::plan::INSTALLABLE_PLAN_WIRE_VERSION;

/// One checked collector view, in the planner's terms: what a window state
/// of the collector must build, one state per series.
///
/// Example (q01): `source_metric: "data"`, `scan_node: 0`, `summary:
/// Sketch(DDSketch)`, `tumbling_window_width_ms: 5000`, `retention_ms:
/// 60000`, `output_metric_name: "data.asap_view.1"`.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorView {
    /// The identity stamped on each of its states.
    pub identity: Arc<ViewIdentity>,
    /// The `Scan`'s `TimeSeries` metric.
    pub source_metric: String,
    /// The `Scan` node below the chain.
    pub scan_node: PhysicalASAPNodeId,
    /// The name its states are emitted under: `<metric>.asap_view.<node_id>`.
    pub output_metric_name: String,
    /// The chain's summary family: a sketch, or an exact accumulator.
    pub summary: SummaryFamily,
    /// The chain's tumbling window width, positive.
    pub tumbling_window_width_ms: u64,
    /// The view node's `retention_ms`: how far back from the newest window
    /// the backend keeps the view's states, so how old a window a
    /// late state may still be merged into.
    pub retention_ms: u64,
}

/// A loaded and checked `collector-views.json`.
#[derive(Debug, Clone)]
pub struct CollectorViews {
    /// One per root of the sub-DAG (`dag.roots`), in that order.
    pub views: Vec<CollectorView>,
    /// The file's collector sub-DAG, which the executor compiles.
    pub dag: PhysicalASAPDAG,
    /// The file's `backend_reads_raw`.
    pub backend_reads_raw: BTreeMap<String, bool>,
    /// The file's `promote_resource_attributes`: the resource attributes
    /// that are labels of every series of their resource.
    pub promote_resource_attributes: Vec<String>,
}

impl CollectorViews {
    /// Whether the raw forward drops `metric`'s samples: the file marks it
    /// `false`. A metric the plan does not read is forwarded.
    pub fn drops_raw(&self, metric: &str) -> bool {
        self.backend_reads_raw.get(metric) == Some(&false)
    }
}

/// Why `collector-views.json` cannot be loaded. Every variant is bad input:
/// the file, or a plan the collector cannot execute.
#[derive(Debug, thiserror::Error)]
pub enum CollectorViewsError {
    /// The file cannot be read.
    #[error("collector_views {path}: {source}")]
    Read {
        /// The configured path.
        path: String,
        /// The I/O error.
        source: std::io::Error,
    },
    /// The file is not a collector-views file of this planner's serde.
    #[error("collector_views: {0}")]
    Parse(#[from] serde_json::Error),
    /// The file was written by a planner of another wire version.
    #[error("collector_views: installable_plan_wire_version {found}, but this collector reads {expected}")]
    WireVersion {
        /// The file's version.
        found: u32,
        /// [`INSTALLABLE_PLAN_WIRE_VERSION`].
        expected: u32,
    },
    /// The file fails the contract's check
    /// ([`CollectorViewsFile::materialized_views`]): the sub-DAG is not a
    /// valid installable DAG, a metric is dropped that no view reads, or
    /// two views have one match key.
    #[error("collector_views: {0}")]
    File(#[from] CollectorViewsFileError),
    /// A root of the sub-DAG is not a materialized view of it.
    #[error("collector_views: root {node} is not a materialized view of the sub-DAG")]
    RootNotAView {
        /// The root's node id.
        node: PhysicalASAPNodeId,
    },
    /// A node, or one of its arguments, is outside the collector's
    /// capabilities.
    #[error("collector_views: node {node}: {field}: {reason}")]
    NotExecutable {
        /// The node's id.
        node: PhysicalASAPNodeId,
        /// The failing field of the node, e.g. `parameters.alpha`.
        field: String,
        /// Why it fails.
        reason: String,
    },
}

fn not_executable(
    node: PhysicalASAPNodeId,
    field: impl Into<String>,
    reason: impl Into<String>,
) -> CollectorViewsError {
    CollectorViewsError::NotExecutable {
        node,
        field: field.into(),
        reason: reason.into(),
    }
}

/// Reads and checks the file at `path` ([`parse`]).
pub fn load(path: &Path) -> Result<CollectorViews, CollectorViewsError> {
    let text = std::fs::read_to_string(path).map_err(|source| CollectorViewsError::Read {
        path: path.display().to_string(),
        source,
    })?;
    parse(&text)
}

/// Parses `collector-views.json` and reads each root into a
/// [`CollectorView`], refusing what the collector cannot execute.
pub fn parse(text: &str) -> Result<CollectorViews, CollectorViewsError> {
    // The version first: a file of another version may not parse as this one.
    #[derive(Deserialize)]
    struct Version {
        installable_plan_wire_version: u32,
    }
    let Version {
        installable_plan_wire_version,
    } = serde_json::from_str(text)?;
    if installable_plan_wire_version != INSTALLABLE_PLAN_WIRE_VERSION {
        return Err(CollectorViewsError::WireVersion {
            found: installable_plan_wire_version,
            expected: INSTALLABLE_PLAN_WIRE_VERSION,
        });
    }
    let file: CollectorViewsFile = serde_json::from_str(text)?;
    // The contract's check: an empty sub-DAG (the planner pushed nothing to
    // the collector) has no views; otherwise validates the DAG. It also
    // refuses a metric dropped that no view reads, and two views of one
    // match key. Each view's key depends only on its node.
    let materialized = file.materialized_views()?;
    let nodes: HashMap<PhysicalASAPNodeId, &PhysicalASAPDAGNode> =
        file.dag.nodes.iter().map(|node| (node.id, node)).collect();
    let capabilities = collector_capabilities();
    let views = file
        .dag
        .roots
        .iter()
        .map(|&root| {
            let view = materialized
                .iter()
                .find(|view| view.node_id == root)
                .ok_or(CollectorViewsError::RootNotAView { node: root })?;
            let (view_state_key, view_selection) =
                ViewMatchKey::of_view(view).to_metadata_texts()?;
            let identity = ViewIdentity {
                plan_id: file.plan_id.clone(),
                node_id: root as u64,
                view_state_key,
                view_selection,
            };
            // A view refreshed once over an absolute window is built by
            // the backend's one ingestion run, never by the collector.
            let ViewRetention::BackFromNewestEvaluationMs(retention_ms) = view.retention() else {
                return Err(not_executable(
                    root,
                    "retention_ms",
                    "a view kept until the plan is removed is refreshed once, not by the collector",
                ));
            };
            leaf_view(&nodes, nodes[&root], &capabilities, identity, retention_ms)
        })
        .collect::<Result<_, _>>()?;
    Ok(CollectorViews {
        views,
        dag: file.dag,
        backend_reads_raw: file.backend_reads_raw,
        promote_resource_attributes: file.promote_resource_attributes,
    })
}

/// Reads root `chain` into a [`CollectorView`]: the chain, then down its
/// input through label `Filter`s to the `Scan`.
fn leaf_view(
    nodes: &HashMap<PhysicalASAPNodeId, &PhysicalASAPDAGNode>,
    chain: &PhysicalASAPDAGNode,
    capabilities: &SourceCapabilities,
    identity: ViewIdentity,
    retention_ms: u64,
) -> Result<CollectorView, CollectorViewsError> {
    let id = chain.id;
    let operator = operator_capability(chain, capabilities)?;
    let Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child,
        summary_type,
        input,
        reduction,
        filter,
        tumbling_window_width_ms,
    }) = &chain.payload
    else {
        return Err(not_executable(
            id,
            "payload",
            format!(
                "a collector view is a SummaryTumblingWindowChain, not {:?}",
                OperatorKind::of(&chain.payload)
            ),
        ));
    };
    if !operator.reductions.contains(&ReductionKind::of(reduction)) {
        return Err(not_executable(
            id,
            "reduction",
            format!("{reduction:?} is not in the collector's capabilities"),
        ));
    }
    if *tumbling_window_width_ms == 0 {
        return Err(not_executable(
            id,
            "tumbling_window_width_ms",
            "must be positive",
        ));
    }
    let summary = match summary_type {
        FieldDataType::ExactAggregate(kind, _) => {
            exact(chain, *kind, input, capabilities)?;
            SummaryFamily::Exact(*kind)
        }
        _ => SummaryFamily::Sketch(sketch(chain, summary_type, input, capabilities)?),
    };

    if let Some(filter) = filter {
        check_label_predicates(
            id,
            "filter",
            filter,
            &nodes[child].output_schema,
            capabilities,
        )?;
    }
    let mut node = nodes[child];
    let (scan_node, metric) = loop {
        let operator = operator_capability(node, capabilities)?;
        match &node.payload {
            Operator::NonASAP(NonASAPOp::Filter { pred, child }) => {
                let input_schema = &nodes[child].output_schema;
                check_label_predicates(node.id, "pred", pred, input_schema, capabilities)?;
                node = nodes[child];
            }
            Operator::NonASAP(NonASAPOp::Scan {
                source,
                predicates,
                schema,
            }) => {
                let source_kind = ScanSourceKind::of(source);
                if !operator.sources.contains(&source_kind) {
                    return Err(not_executable(
                        node.id,
                        "source",
                        format!("{source_kind:?} is not in the collector's capabilities"),
                    ));
                }
                let Source::TimeSeries { metric } = source else {
                    return Err(not_executable(
                        node.id,
                        "source",
                        "a collector view reads a TimeSeries source",
                    ));
                };
                for pred in predicates {
                    check_label_predicates(node.id, "predicates", pred, schema, capabilities)?;
                }
                break (node.id, metric.clone());
            }
            other => {
                return Err(not_executable(
                    node.id,
                    "payload",
                    format!(
                        "a collector view reads a Scan through label Filters only, not {:?}",
                        OperatorKind::of(other)
                    ),
                ))
            }
        }
    };
    Ok(CollectorView {
        identity: Arc::new(identity),
        output_metric_name: view_metric_name(&metric, id as u64),
        source_metric: metric,
        scan_node,
        summary,
        tumbling_window_width_ms: *tumbling_window_width_ms,
        retention_ms,
    })
}

/// `node`'s operator entry in the capabilities.
fn operator_capability<'c>(
    node: &PhysicalASAPDAGNode,
    capabilities: &'c SourceCapabilities,
) -> Result<&'c OperatorCapability, CollectorViewsError> {
    let kind = OperatorKind::of(&node.payload);
    capabilities.operator(kind).ok_or_else(|| {
        not_executable(
            node.id,
            "payload",
            format!("{kind:?} is not in the collector's capabilities"),
        )
    })
}

/// The chain's sketch, from its summary type, with its input and θ checked
/// against the capabilities' `supported_summaries` entry.
fn sketch(
    chain: &PhysicalASAPDAGNode,
    summary_type: &FieldDataType,
    input: &SummaryUpdate,
    capabilities: &SourceCapabilities,
) -> Result<SketchAlgorithm, CollectorViewsError> {
    let id = chain.id;
    let FieldDataType::Sketch(algorithm) = summary_type else {
        return Err(not_executable(
            id,
            "summary_type",
            format!("{summary_type:?} is not a sketch the collector builds"),
        ));
    };
    let entry = capabilities
        .executor
        .supported_summaries
        .iter()
        .find(|entry| entry.summary.summary_type == *algorithm)
        .ok_or_else(|| {
            not_executable(
                id,
                "summary_type",
                format!("{algorithm:?} is not in the collector's capabilities"),
            )
        })?;
    match entry.input {
        SummaryInputKind::Value => {
            if *input != sample_value() {
                return Err(not_executable(
                    id,
                    "input",
                    format!("{algorithm:?} reads the sample value, not {input:?}"),
                ));
            }
        }
        // The view executor encodes value-input sketches only (DDSketch,
        // KLL).
        SummaryInputKind::Label => {
            return Err(not_executable(
                id,
                "input",
                format!("a per-series {algorithm:?} chain over a label item is not built yet"),
            ))
        }
    }

    let Some(parameters) = &chain.parameters else {
        return Err(not_executable(id, "parameters", "a sketch view needs θ"));
    };
    if sketch_type_spec_of(parameters).map(|spec| spec.algorithm) != Some(*algorithm) {
        return Err(not_executable(
            id,
            "parameters",
            format!("{parameters:?} does not size {algorithm:?}"),
        ));
    }
    // θ's fields by name, e.g. {"alpha": 0.05}.
    let serde_json::Value::Object(variant) = serde_json::to_value(parameters)? else {
        unreachable!("θ serializes as an object");
    };
    let fields = variant
        .into_values()
        .next()
        .and_then(|fields| fields.as_object().cloned())
        .unwrap_or_default();
    for (name, value) in &fields {
        let field = format!("parameters.{name}");
        let range = entry
            .parameters
            .get(name)
            .ok_or_else(|| not_executable(id, &field, "not a size the collector sets"))?;
        let value = value
            .as_f64()
            .ok_or_else(|| not_executable(id, &field, format!("{value} is not a number")))?;
        if !range.contains(value) {
            return Err(not_executable(
                id,
                &field,
                format!(
                    "{value} is outside the collector's range {}",
                    serde_json::to_string(range)?
                ),
            ));
        }
    }
    if let Some(missing) = entry
        .parameters
        .keys()
        .find(|name| !fields.contains_key(*name))
    {
        return Err(not_executable(
            id,
            format!("parameters.{missing}"),
            "missing",
        ));
    }
    Ok(*algorithm)
}

/// Checks an exact accumulator chain of `kind`: the capabilities'
/// `exact_accumulators` list it, it folds each sample's value, and has no θ.
fn exact(
    chain: &PhysicalASAPDAGNode,
    kind: ExactKind,
    input: &SummaryUpdate,
    capabilities: &SourceCapabilities,
) -> Result<(), CollectorViewsError> {
    let id = chain.id;
    if !capabilities.exact_accumulators.contains(&kind) {
        return Err(not_executable(
            id,
            "summary_type",
            format!(
                "the collector builds the exact accumulators {:?}, not {kind:?}",
                capabilities.exact_accumulators
            ),
        ));
    }
    if *input != sample_value() {
        return Err(not_executable(
            id,
            "input",
            format!("an exact {kind:?} reads the sample value, not {input:?}"),
        ));
    }
    if let Some(parameters) = &chain.parameters {
        return Err(not_executable(
            id,
            "parameters",
            format!("an exact {kind:?} has no θ, not {parameters:?}"),
        ));
    }
    Ok(())
}

/// A summary update that folds each sample's value.
fn sample_value() -> SummaryUpdate {
    SummaryUpdate {
        item: None,
        weight: SummaryInputExpr::Column(ColumnRef::SampleValue),
    }
}

/// The `SKETCH_TYPES` row θ `parameters` size: the one whose algorithm's
/// planner parameter list (`parameter_list`) holds θ's variant, e.g.
/// `DDSketch { alpha }` for DDSketch, `Cms { width, depth }` for Count-Min.
pub(crate) fn sketch_type_spec_of(parameters: &SketchParams) -> Option<&'static SketchTypeSpec> {
    let variant = variant_name(parameters);
    SKETCH_TYPES.iter().find(|spec| {
        parameter_list(spec.algorithm)
            .first()
            .is_some_and(|listed| variant_name(listed) == variant)
    })
}

/// Checks that `pred` (field `field` of node `node`, over `schema`) is a
/// conjunction of `label <op> "literal"` with `op` in the capabilities'
/// `predicate_ops`.
fn check_label_predicates(
    node: PhysicalASAPNodeId,
    field: &str,
    pred: &Predicate<PhysicalASAPNodeId>,
    schema: &Schema,
    capabilities: &SourceCapabilities,
) -> Result<(), CollectorViewsError> {
    let unsupported = |what: String| not_executable(node, field, what);
    let mut pending = vec![&pred.0];
    while let Some(expr) = pending.pop() {
        match expr {
            ScalarExpr::BoolAnd(terms) => pending.extend(terms.iter().rev()),
            ScalarExpr::Compare {
                left,
                op,
                right,
                semantics,
            } => {
                // SQL's `l != 'v'` excludes rows without `l` (NULL); PromQL's
                // `!=` keeps them. The collector's label columns read a
                // missing label as "", never NULL, so only PromQL's is built.
                if *op == CompareOpKind::Ne && *semantics != ExprSemantics::Promql {
                    return Err(unsupported(format!(
                        "{op:?} with {semantics:?} semantics is not supported"
                    )));
                }
                let (ScalarExpr::Column(column), ScalarExpr::Literal(ScalarValue::Utf8(value))) =
                    (left.as_ref(), right.as_ref())
                else {
                    return Err(unsupported(format!(
                        "only a label compared with a string literal is supported, not {expr:?}"
                    )));
                };
                if !capabilities.predicate_ops.contains(op) {
                    return Err(unsupported(format!(
                        "{op:?} is not in the collector's predicate_ops"
                    )));
                }
                let label = schema
                    .fields
                    .get(*column)
                    .filter(|f| f.dtype == FieldDataType::Plain(DataType::Utf8))
                    .ok_or_else(|| unsupported(format!("column {column} is not a label")))?;
                // PromQL's `l=""` also matches series without `l`; the
                // collector's label columns read a missing label as "", so
                // the executor would match them too, but v1 has no test of
                // it and keeps refusing it.
                if value.is_empty() {
                    return Err(unsupported(format!(
                        "a matcher on {:?} with an empty value is not supported",
                        label.name
                    )));
                }
            }
            other => {
                return Err(unsupported(format!(
                    "only conjunctions of label matchers are supported, not {other:?}"
                )))
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const Q01: &str = include_str!("../../tests/fixtures/collector-views/q01/collector-views.json");
    const Q01_LABELS: &str = include_str!(
        "../../tests/fixtures/collector-views/q01-label-matchers/collector-views.json"
    );

    /// The installed plan the fixture's sub-DAG was cut from (the planner's
    /// `InstallablePlan` file).
    #[derive(Deserialize)]
    struct InstalledPlan {
        dag: PhysicalASAPDAG,
    }

    /// `edit` applied to the q01 file's JSON.
    fn q01_with(edit: impl FnOnce(&mut serde_json::Value)) -> String {
        let mut file: serde_json::Value = serde_json::from_str(Q01).unwrap();
        edit(&mut file);
        file.to_string()
    }

    fn chain(file: &mut serde_json::Value) -> &mut serde_json::Value {
        &mut file["dag"]["nodes"][1]
    }

    fn refused_field(text: &str) -> (PhysicalASAPNodeId, String) {
        match parse(text) {
            Err(CollectorViewsError::NotExecutable { node, field, .. }) => (node, field),
            other => panic!("expected NotExecutable, got {other:?}"),
        }
    }

    /// The q01 fixture's view: DDSketch α 0.05 per series in 5 s windows over
    /// `data`, named and keyed as the installed plan's node 1.
    #[test]
    fn q01_loads_one_ddsketch_view_with_the_installed_plans_identity() {
        let installed: InstalledPlan = serde_json::from_str(include_str!(
            "../../tests/fixtures/collector-views/q01/installed-plan.json"
        ))
        .unwrap();
        let loaded = parse(Q01).expect("q01 loads");
        let [view] = loaded.views.as_slice() else {
            panic!("one view");
        };
        assert_eq!(view.identity.plan_id, installed.dag.plan_id());
        assert_eq!(view.identity.node_id, 1);
        let installed_view = installed
            .dag
            .materialized_views()
            .unwrap()
            .into_iter()
            .find(|v| v.node_id == 1)
            .unwrap();
        assert_eq!(
            view.identity.view_state_key,
            serde_json::to_string(installed_view.view_state_key()).unwrap()
        );
        assert!(view
            .identity
            .view_state_key
            .ends_with(r#""window":{"tumbling":{"width_ms":5000}},"logical_properties":{"parameters":{"DDSketch":{"alpha":0.05}}}}"#));
        assert_eq!(view.source_metric, "data");
        assert_eq!(view.scan_node, 0);
        assert_eq!(view.output_metric_name, "data.asap_view.1");
        assert_eq!(
            view.summary,
            SummaryFamily::Sketch(SketchAlgorithm::DDSketch)
        );
        assert_eq!(view.tumbling_window_width_ms, 5000);
        assert_eq!(view.retention_ms, 60_000);
        assert!(loaded.drops_raw("data"));
        assert!(!loaded.drops_raw("not_in_the_plan"));
    }

    /// q01 with its sub-DAG emptied, as the planner writes it when nothing
    /// is pushed to the collector.
    fn q01_with_empty_dag() -> String {
        q01_with(|file| {
            file["dag"] = serde_json::json!({
                "nodes": [], "edges": [], "roots": [], "scalar_roots": []
            });
            file["backend_reads_raw"] = serde_json::json!({"data": true});
        })
    }

    /// An empty sub-DAG loads with no views, and the raw forward keeps
    /// every metric.
    #[test]
    fn an_empty_dag_loads_with_no_views() {
        let loaded = parse(&q01_with_empty_dag()).expect("an empty sub-DAG loads");
        assert!(loaded.views.is_empty());
        assert!(!loaded.drops_raw("data"));
    }

    /// An empty sub-DAG that still marks `data` dropped would lose `data`'s
    /// samples (no view builds them): refused.
    #[test]
    fn an_empty_dag_that_drops_a_metric_is_refused() {
        let text = q01_with(|file| {
            file["dag"] = serde_json::json!({
                "nodes": [], "edges": [], "roots": [], "scalar_roots": []
            });
        });
        assert!(
            matches!(
                parse(&text),
                Err(CollectorViewsError::File(
                    CollectorViewsFileError::RawDroppedWithoutView { ref metric }
                )) if metric == "data"
            ),
            "{:?}",
            parse(&text)
        );
    }

    /// q01 with its view twice (a second chain node 2 of the same
    /// definition over the same `Scan`): a receiver could not tell the two
    /// views' states apart, so the contract's check refuses the file.
    #[test]
    fn two_views_of_one_match_key_are_refused() {
        let text = q01_with(|file| {
            let dag = &mut file["dag"];
            let mut copy = dag["nodes"][1].clone();
            copy["id"] = 2.into();
            dag["nodes"].as_array_mut().unwrap().push(copy);
            let mut edge = dag["edges"][0].clone();
            edge["consumer"] = 2.into();
            dag["edges"].as_array_mut().unwrap().push(edge);
            dag["roots"] = serde_json::json!([1, 2]);
        });
        assert!(
            matches!(
                parse(&text),
                Err(CollectorViewsError::File(
                    CollectorViewsFileError::SharedMatchKey(shared)
                )) if (shared.first, shared.second) == (1, 2)
            ),
            "{:?}",
            parse(&text)
        );
    }

    /// A sub-DAG with nodes but no roots is not what the planner writes: it
    /// is still refused.
    #[test]
    fn nodes_without_roots_are_refused() {
        let text = q01_with(|file| file["dag"]["roots"] = serde_json::json!([]));
        assert!(
            matches!(
                parse(&text),
                Err(CollectorViewsError::File(
                    CollectorViewsFileError::InvalidDag(_)
                ))
            ),
            "{:?}",
            parse(&text)
        );
    }

    /// The contract's `views_by_match_key` finds q01's one view, node 1,
    /// under the match key the loader stamps on its states.
    #[test]
    fn q01_views_by_match_key_is_its_one_view() {
        let file: CollectorViewsFile = serde_json::from_str(Q01).unwrap();
        let [(key, node)] = file.views_by_match_key().unwrap().try_into().unwrap();
        assert_eq!(node, 1);
        let identity = &parse(Q01).unwrap().views[0].identity;
        assert_eq!(
            key.to_metadata_texts().unwrap(),
            (
                identity.view_state_key.clone(),
                identity.view_selection.clone()
            )
        );
    }

    /// `data{region="r0", service!="s1"}`: the `Scan`'s predicates are
    /// label matchers the collector accepts (the executor applies them).
    #[test]
    fn scan_label_matchers_are_accepted() {
        assert_eq!(parse(Q01_LABELS).expect("loads").views.len(), 1);
    }

    #[test]
    fn another_wire_version_is_refused() {
        let text = q01_with(|f| f["installable_plan_wire_version"] = 15.into());
        assert!(matches!(
            parse(&text),
            Err(CollectorViewsError::WireVersion {
                found: 15,
                expected: INSTALLABLE_PLAN_WIRE_VERSION
            })
        ));
    }

    /// A sketch outside the capabilities' `supported_summaries` (KMV).
    #[test]
    fn an_unsupported_sketch_is_refused_naming_node_and_field() {
        let text = q01_with(|f| {
            let chain = chain(f);
            chain["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
                serde_json::json!({"Sketch": "KMV"});
            chain["parameters"] = serde_json::json!({"Kmv": {"k": 1024}});
        });
        assert_eq!(refused_field(&text), (1, "summary_type".into()));
    }

    /// α = 1.5 is outside DDSketch's `(0, 1)`: refused, not defaulted.
    #[test]
    fn an_out_of_range_parameter_is_refused() {
        let text = q01_with(|f| {
            chain(f)["parameters"] = serde_json::json!({"DDSketch": {"alpha": 1.5}});
        });
        let Err(CollectorViewsError::NotExecutable {
            node,
            field,
            reason,
        }) = parse(&text)
        else {
            panic!("refused");
        };
        assert_eq!((node, field.as_str()), (1, "parameters.alpha"));
        assert!(reason.contains("1.5"), "{reason}");
    }

    /// θ of another sketch than the chain's.
    #[test]
    fn parameters_of_another_sketch_are_refused() {
        let text = q01_with(|f| chain(f)["parameters"] = serde_json::json!({"Kll": {"k": 200}}));
        assert_eq!(refused_field(&text), (1, "parameters".into()));
    }

    /// An empty matcher value is refused.
    #[test]
    fn an_empty_matcher_value_is_refused() {
        let mut file: serde_json::Value = serde_json::from_str(Q01_LABELS).unwrap();
        file["dag"]["nodes"][0]["payload"]["NonASAP"]["Scan"]["predicates"][0]["Compare"]
            ["right"] = serde_json::json!({"Literal": {"Utf8": ""}});
        assert_eq!(refused_field(&file.to_string()), (0, "predicates".into()));
    }

    #[test]
    fn a_root_that_is_not_a_view_is_refused() {
        // The `Scan` (node 0) as a second root: a valid DAG, not a view.
        let text = q01_with(|f| f["dag"]["roots"] = serde_json::json!([0, 1]));
        assert!(matches!(
            parse(&text),
            Err(CollectorViewsError::RootNotAView { node: 0 })
        ));
    }

    #[test]
    fn an_invalid_sub_dag_is_refused() {
        let text = q01_with(|f| f["dag"]["roots"] = serde_json::json!([7]));
        assert!(matches!(
            parse(&text),
            Err(CollectorViewsError::File(
                CollectorViewsFileError::InvalidDag(_)
            ))
        ));
    }

    /// `window_close_delay_ms` is required: a file without it is refused.
    #[test]
    fn a_file_without_the_window_close_delay_is_refused() {
        let text = q01_with(|f| {
            f.as_object_mut().unwrap().remove("window_close_delay_ms");
        });
        assert!(matches!(parse(&text), Err(CollectorViewsError::Parse(_))));
    }

    #[test]
    fn unknown_fields_are_refused() {
        let text = q01_with(|f| f["extra"] = 1.into());
        assert!(matches!(parse(&text), Err(CollectorViewsError::Parse(_))));
    }

    const EXACT: &str =
        include_str!("../../tests/fixtures/collector-views/exact/collector-views.json");

    /// `EXACT` with `edit` applied to its `Sum` chain node.
    fn exact_sum_with(edit: impl FnOnce(&mut serde_json::Value)) -> (String, PhysicalASAPNodeId) {
        let mut file: serde_json::Value = serde_json::from_str(EXACT).unwrap();
        let node = file["dag"]["nodes"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|n| {
                n["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"]
                    == serde_json::json!({"ExactAggregate": ["Sum", "Sum"]})
            })
            .unwrap();
        let id = node["id"].as_u64().unwrap() as PhysicalASAPNodeId;
        edit(node);
        (file.to_string(), id)
    }

    /// The control plane's cut of `sum`, `count`, `avg`, `min` and
    /// `max_over_time(data[1m])`: four exact views, `Sum`, `Count`, `Min`
    /// and `Max` per series in 5 s windows, with no θ; `data` is not read
    /// raw.
    #[test]
    fn exact_views_load() {
        let loaded = parse(EXACT).expect("loads");
        let mut families: Vec<SummaryFamily> = loaded.views.iter().map(|v| v.summary).collect();
        families.sort_by_key(|f| format!("{f:?}"));
        assert_eq!(
            families,
            [
                ExactKind::Count,
                ExactKind::Max,
                ExactKind::Min,
                ExactKind::Sum
            ]
            .map(SummaryFamily::Exact)
        );
        for view in &loaded.views {
            assert_eq!(view.source_metric, "data");
            assert_eq!(view.tumbling_window_width_ms, 5_000);
        }
        assert!(loaded.drops_raw("data"));
    }

    /// An exact chain of a kind the capabilities' `exact_accumulators` do
    /// not list (a `Counter`) is refused at `summary_type`.
    #[test]
    fn an_unlisted_exact_kind_is_refused() {
        let (text, id) = exact_sum_with(|node| {
            node["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
                serde_json::json!({"ExactAggregate": ["Counter", "Counter"]});
            node["output_schema"]["fields"][1]["dtype"] =
                serde_json::json!({"ExactAggregate": ["Counter", "Counter"]});
        });
        assert_eq!(refused_field(&text), (id, "summary_type".into()));
    }

    /// An exact chain over anything but the sample value, or with θ, is
    /// refused.
    #[test]
    fn an_exact_chain_needs_the_sample_value_and_no_theta() {
        let (text, id) = exact_sum_with(|node| {
            node["payload"]["ASAP"]["SummaryTumblingWindowChain"]["input"]["weight"] =
                serde_json::json!({"Constant": 1.0});
        });
        assert_eq!(refused_field(&text), (id, "input".into()));
        let (text, id) = exact_sum_with(|node| {
            node["parameters"] = serde_json::json!({"DDSketch": {"alpha": 0.05}});
        });
        assert_eq!(refused_field(&text), (id, "parameters".into()));
    }
}
