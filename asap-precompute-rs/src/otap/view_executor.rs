//! Builds the states of an installed plan's collector views on
//! ASAPQuery's executor (`asap-executor`).
//!
//! Views of one source metric, tumbling width, retention and accepted-values key
//! form a refresh group; each open window `(end - width, end]` of a group is one
//! executor ingestion run fed by a stream `DataStore`. A sample closes the
//! group's windows ending before its own; [`ViewExecutor::close_idle`]
//! closes by wall clock. Late samples within retention go to a late
//! run of their window. [`ViewExecutor::emit_open`] emits the open windows' runs so far
//! without closing them. Each emitted state carries a [`StateSequence`]
//! (sequence 0 = full, n = delta on n − 1). Runs execute on one
//! single-threaded [`LocalPool`], driven to a stall after every batch and
//! every close.
//!
//! See `docs/data_model.md` (collector views) for series identity, the
//! state encoding and the state sequence rules.

use std::cell::RefCell;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::Arc;

use asap_executor::arrow::array::{
    ArrayRef, AsArray, DictionaryArray, Float64Array, StringArray, TimestampMillisecondArray,
    UInt32Array,
};
use asap_executor::arrow::datatypes::UInt32Type;
use asap_executor::factory::{create_planner_accumulator, AccumulatorUpdater};
use asap_executor::physical_planner::{compile, CompiledPhysicalDAG};
use asap_executor::runtime::{IngestionOutputs, Limits, OutputStream, RunContext, Scope};
use asap_executor::sources::{DataStore, MaterializedViewRequest, RawDataRequest};
use asap_executor::summary_kernels::{DDSketchAccumulator, DatasketchesKLLAccumulator};
use asap_executor::values::SchemaRef;
use asap_executor::Error;
use asap_executor::{Batch, BatchColumn, StateColumn};
use asap_sketchlib::SketchAlgorithm;
use asap_types::ir::operator::Source;
use asap_types::ir::scalar::{resolve_column_ref, ColumnRef};
use asap_types::ir::schema::{DataType, FieldDataType, PROMQL_SERIES_IDENTITY};
use asap_types::ir::{ASAPOp, Operator};
use asap_types::plan::materialized_view::MaterializedView;
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::summary_type::SummaryFamily;
use futures::channel::mpsc::{unbounded, UnboundedReceiver, UnboundedSender};
use futures::executor::LocalPool;
use futures::task::LocalSpawnExt;
use futures::StreamExt;

use super::codec::ScalarPoint;
use super::config::SKETCH_TYPES;
use super::views_file::{CollectorView, CollectorViews};
use crate::envelope::{SketchType, StateEnvelope, StateSequence, ViewIdentity};
use crate::matchers::write_series_key;
use crate::observation::{KeyValue, Observation, ObservationValueKind, SourceDescriptor};
use crate::window::{idle_closed_through_ms, take_closed_windows, window_end_ms};
use asap_collector_contract::exact_state::frame_exact_state;
use asap_collector_contract::prometheus_labels::ResourceLabels;

/// The memory one window's run may hold (its states and queued batches)
/// before the executor fails it.
const RUN_MEMORY_LIMIT_BYTES: usize = 1 << 30;

/// An OTLP delta point's temporality, as `asap_sketches` stamps its states.
const DELTA_TEMPORALITY: i32 =
    otel_arrow_dfe_pdata_views::views::metrics::AggregationTemporality::Delta as i32;

/// The hasher of [`SourceMetric::by_identity`]. Unit tests hash every
/// identity alike, so each lookup there is decided by comparing the bytes, as
/// a hash collision is.
#[cfg(not(test))]
type IdentityHasher = ahash::RandomState;
#[cfg(test)]
type IdentityHasher = std::hash::BuildHasherDefault<tests::CollidingHasher>;

/// One sample routed to a refresh group: (series id, timestamp ms, value).
type Row = (u32, u64, f64);

/// The collector views of one installed plan, built on the executor.
pub struct ViewExecutor {
    /// This instance's collector instance id, stamped on every state.
    instance_id: u64,
    /// The views' compiled sub-DAG; `None` when there is no view.
    compiled: Option<CompiledPhysicalDAG>,
    /// The views, by source metric name.
    metrics: HashMap<String, SourceMetric, ahash::RandomState>,
    pool: LocalPool,
    /// Per view, in [`CollectorViews::views`] order.
    counts: Vec<ViewSampleCounts>,
}

/// What one view did with the samples of its metric so far. The views of a
/// refresh group share its windows, retention and accepted-values key, so a
/// sample dropped or rejected for one is dropped or rejected for each; a value one
/// view's summary refuses is rejected for that view's group only.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViewSampleCounts {
    /// Taken into one of the view's open windows, or, late, into a
    /// late state of its window.
    pub folded: u64,
    /// Late, of a window beyond the view's retention: dropped.
    pub beyond_retention: u64,
    /// A value the view's summary refuses: dropped.
    pub rejected: u64,
}

/// The states one call emitted: closed windows, late runs and, for
/// [`ViewExecutor::emit_open`], open windows' runs so far.
#[derive(Debug, Default)]
pub struct Emitted {
    /// One per (view, series) of each closed window, and with
    /// [`ViewExecutor::emit_open`] of each open window.
    pub states: Vec<StateEnvelope>,
    /// One per (view, series) of each closed late run: the state of
    /// the window's late samples only, encoded as the window's own.
    pub late_states: Vec<StateEnvelope>,
    /// Each window lost to a failed run or batch, e.g. `data, window ending
    /// 1767225600000: <executor error>`.
    pub failures: Vec<String>,
}

/// One source metric: its series and the refresh groups reading it.
struct SourceMetric {
    /// Series key (`write_series_key` of the series' Prometheus labels:
    /// Prometheus' label-set text, so values holding `;`, `=` or quotes
    /// never merge two series) to series id.
    ids: HashMap<String, u32, ahash::RandomState>,
    /// [`ScalarPoint::identity`] to series id: each attribute order a
    /// series' points arrived in.
    by_identity: HashMap<Box<[u8]>, u32, IdentityHasher>,
    /// By series id; `None` once evicted, until the id is reused.
    series: Vec<Option<Series>>,
    /// Evicted ids, reused first.
    free_ids: Vec<u32>,
    groups: Vec<RefreshGroup>,
    /// Reused buffer for the series key of the point being interned.
    key: String,
    /// Resource attributes that are labels (`collector-views.json`'s
    /// `promote_resource_attributes`), by their OTLP names.
    promote_resource_attributes: Arc<[String]>,
    /// Per series id, its code in the batch being built (`u32::MAX`: none).
    codes: Vec<u32>,
}

/// What a series' states are emitted with.
struct Series {
    /// The key it is interned under.
    key: String,
    /// The `$promql_series_identity` text: the series id in decimal.
    identity: Box<str>,
    /// The attributes of its first point, emitted with its states.
    resource_labels: Vec<KeyValue>,
    labels: Vec<KeyValue>,
    /// Its Prometheus labels, sorted by name: what `Scan` label columns
    /// read.
    prometheus_labels: Vec<KeyValue>,
    source: Arc<SourceDescriptor>,
    /// The latest window end (ms), over the groups, that holds a sample of
    /// it; once every group has closed the window after it, the series is
    /// evicted.
    last_window_end_ms: u64,
}

/// The views of one source metric, one tumbling width, one retention and
/// one accepted-values key.
struct RefreshGroup {
    width_ms: u64,
    retention_ms: u64,
    /// [`accepted_values_key`] of every view of the group.
    accepted_values_key: String,
    /// The views' root node ids, in [`Self::views`] order.
    roots: Vec<u64>,
    views: Vec<GroupView>,
    /// The distinct `Scan` nodes below the views.
    scan_nodes: Vec<PhysicalASAPNodeId>,
    /// The distinct `Scan` schemas.
    scans: Vec<ScanSlot>,
    /// Every window ending at or before this has closed (ms).
    closed_through_ms: u64,
    /// Open windows by end (ms).
    windows: BTreeMap<u64, WindowRun>,
    /// Open late runs of closed windows, by window end (ms).
    late_runs: BTreeMap<u64, WindowRun>,
    /// Per window end (ms) still within retention, per series (by the hash
    /// of its key, which outlives its reusable id), the sequence of its next
    /// state. Every view of the group filters series by labels only, so a
    /// series has a state in every view taking it whenever it has one in
    /// any: one sequence per (group, series, window) is the sequence of
    /// each (view, series, window) state sequence.
    sequences: BTreeMap<u64, HashMap<u64, u64>>,
    /// The on-time samples taken since the last flush.
    rows: Vec<Row>,
    /// The late samples within retention taken since the last flush.
    late_rows: Vec<Row>,
}

/// What a view's states are emitted as, and the values its summary takes.
struct GroupView {
    /// Its position in [`CollectorViews::views`].
    index: usize,
    identity: Arc<ViewIdentity>,
    output_metric_name: String,
    summary: SummaryFamily,
    sketch_type: SketchType,
    /// The executor's kernel for the view's summary, used only to check a
    /// value as the run will.
    value_checker: Box<dyn AccumulatorUpdater>,
}

/// One `Scan` schema of a refresh group, read by `readers` `Scan` nodes.
struct ScanSlot {
    schema: SchemaRef,
    columns: Vec<ScanColumn>,
    readers: usize,
}

/// How a batch fills one `Scan` column.
enum ScanColumn {
    Timestamp,
    Value,
    Identity,
    /// The series' Prometheus label of this name.
    Label(String),
}

/// One open window's ingestion run.
struct WindowRun {
    /// Per scan slot, the stream of each of its readers. Dropping them ends
    /// the run's input.
    senders: Vec<Vec<UnboundedSender<Batch>>>,
    /// Set when the run finishes.
    result: RunResult,
    /// The samples sent to the run, by series id, when the group has an
    /// exact view: an exact state does not count its samples (a `Sum` keeps
    /// its sum only), so its envelope's `count` comes from here.
    sample_counts: Option<Vec<u64>>,
}

/// A window's run outcome, set by the run's task when it finishes.
type RunResult = Rc<RefCell<Option<Result<IngestionOutputs<Batch>, Error>>>>;

/// The raw data of one window's run: per `Scan` schema, one stream per
/// reader. `Scan`s of equal schema read the same batches, so which of them
/// takes which stream does not matter.
struct WindowStore {
    receivers: RefCell<Vec<(SchemaRef, UnboundedReceiver<Batch>)>>,
}

impl DataStore for WindowStore {
    fn read_raw_data(
        &self,
        _source: &Source,
        request: &RawDataRequest,
        _context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let mut receivers = self.receivers.borrow_mut();
        let index = receivers
            .iter()
            .position(|(schema, _)| schema == request.schema)
            .ok_or_else(|| Error::Invalid("a Scan without a collector stream".into()))?;
        let (_, receiver) = receivers.swap_remove(index);
        Ok(receiver.map(Ok).boxed_local())
    }

    fn read_materialized_view(
        &self,
        view: &MaterializedView,
        _request: &MaterializedViewRequest,
        _context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        Err(Error::Invalid(format!(
            "a collector view reads no stored view (node {})",
            view.node_id
        )))
    }
}

impl ViewExecutor {
    /// Compiles `views`' sub-DAG with every view as a root, and groups the
    /// views by source metric and tumbling width. Fails on a view whose
    /// states the collector cannot encode.
    pub fn new(views: &CollectorViews) -> Result<Self, Error> {
        Self::with_instance_id(views, random_instance_id())
    }

    /// [`Self::new`] with collector instance id `instance_id` (tests, and golden bytes).
    pub fn with_instance_id(views: &CollectorViews, instance_id: u64) -> Result<Self, Error> {
        let roots: Vec<u64> = views.views.iter().map(|v| v.identity.node_id).collect();
        // No views (the planner pushed nothing to the collector): nothing
        // to compile, and every point is ignored.
        if roots.is_empty() {
            return Ok(Self {
                instance_id,
                compiled: None,
                metrics: HashMap::default(),
                pool: LocalPool::new(),
                counts: Vec::new(),
            });
        }
        let compiled = compile(&views.dag, &[], &roots)?;
        let promote_resource_attributes: Arc<[String]> =
            views.promote_resource_attributes.clone().into();
        let mut metrics: HashMap<String, SourceMetric, ahash::RandomState> = HashMap::default();
        for (index, view) in views.views.iter().enumerate() {
            let metric = metrics
                .entry(view.source_metric.clone())
                .or_insert_with(|| SourceMetric {
                    ids: HashMap::default(),
                    by_identity: HashMap::default(),
                    series: Vec::new(),
                    free_ids: Vec::new(),
                    groups: Vec::new(),
                    key: String::new(),
                    codes: Vec::new(),
                    promote_resource_attributes: Arc::clone(&promote_resource_attributes),
                });
            let accepted_values_key = accepted_values_key(view, &views.dag);
            let group = match metric.groups.iter().position(|g| {
                g.width_ms == view.tumbling_window_width_ms
                    && g.retention_ms == view.retention_ms
                    && g.accepted_values_key == accepted_values_key
            }) {
                Some(group) => group,
                None => {
                    metric.groups.push(RefreshGroup::new(
                        view.tumbling_window_width_ms,
                        view.retention_ms,
                        accepted_values_key,
                    ));
                    metric.groups.len() - 1
                }
            };
            metric.groups[group].add(index, view, &views.dag, &compiled)?;
        }
        Ok(Self {
            instance_id,
            compiled: Some(compiled),
            metrics,
            pool: LocalPool::new(),
            counts: vec![ViewSampleCounts::default(); views.views.len()],
        })
    }

    /// Takes one point: a float sample of a metric a view reads goes to
    /// every refresh group of the metric whose sketches take its value, to its
    /// window if open, else to a late state of its window if within the
    /// group's retention (otherwise that group drops and counts it); any
    /// other point is ignored. Built at the next [`Self::flush`].
    pub fn observe(&mut self, obs: &Observation) {
        if obs.value.kind != ObservationValueKind::Float {
            return;
        }
        self.take(&obs.metric, obs.timestamp_ms, obs.value.float, |metric| {
            metric.intern(obs)
        });
    }

    /// [`Self::observe`] of a point read in place
    /// ([`super::codec::decode_each_scalar`]): a point whose identity was
    /// seen before finds its series without decoding its labels.
    pub fn observe_point(&mut self, point: &ScalarPoint<'_>) {
        self.take(point.metric, point.timestamp_ms, point.value, |metric| {
            metric.intern_point(point)
        });
    }

    /// [`Self::observe`] of a float sample, its series id from `intern`
    /// (called at most once: when the first group takes the sample).
    fn take(
        &mut self,
        metric: &str,
        timestamp_ms: u64,
        value: f64,
        mut intern: impl FnMut(&mut SourceMetric) -> u32,
    ) {
        let Some(metric) = self.metrics.get_mut(metric) else {
            return;
        };
        let mut id = None;
        for group in 0..metric.groups.len() {
            let refresh_group = &mut metric.groups[group];
            if !refresh_group.takes(value) {
                for view in &refresh_group.views {
                    self.counts[view.index].rejected += 1;
                }
                continue;
            }
            let on_time = refresh_group.admit(timestamp_ms);
            if !on_time && !refresh_group.retains(timestamp_ms) {
                for view in &refresh_group.views {
                    self.counts[view.index].beyond_retention += 1;
                }
                continue;
            }
            for view in &refresh_group.views {
                self.counts[view.index].folded += 1;
            }
            let end = window_end_ms(timestamp_ms, refresh_group.width_ms);
            let id = *id.get_or_insert_with(|| intern(metric));
            let series = metric.series[id as usize].as_mut().expect("interned");
            series.last_window_end_ms = series.last_window_end_ms.max(end);
            let refresh_group = &mut metric.groups[group];
            let rows = if on_time {
                &mut refresh_group.rows
            } else {
                &mut refresh_group.late_rows
            };
            rows.push((id, timestamp_ms, value));
        }
    }

    /// Sends the samples taken since the last flush to their windows' runs
    /// (late ones to late runs), then closes the windows they passed.
    /// Late runs stay open.
    pub fn flush(&mut self) -> Emitted {
        let mut emitted = Emitted::default();
        self.send(&mut emitted);
        self.finish_runs(&mut emitted, false, false);
        emitted
    }

    /// Like [`Self::flush`], then emits every open window's samples taken
    /// since its last emission, leaving the window open: a later sample of
    /// it starts a new run, emitted at the next emission or the close as a
    /// delta on this one. The processor calls it every
    /// `open_window_emit_interval_ms`.
    pub fn emit_open(&mut self) -> Emitted {
        let mut emitted = Emitted::default();
        self.send(&mut emitted);
        self.finish_runs(&mut emitted, false, true);
        emitted
    }

    /// Like [`Self::flush`], then closes every window ending before the
    /// window holding `now_ms` (the processor's idle timer, `now_ms` already
    /// less the queued-points wait) and every late run.
    pub fn close_idle(&mut self, now_ms: u64) -> Emitted {
        let mut emitted = Emitted::default();
        self.send(&mut emitted);
        for group in self.metrics.values_mut().flat_map(|m| &mut m.groups) {
            let through = idle_closed_through_ms(now_ms, group.width_ms);
            group.closed_through_ms = group.closed_through_ms.max(through);
        }
        self.finish_runs(&mut emitted, true, false);
        emitted
    }

    /// Like [`Self::flush`], then closes every open window and late
    /// run (shutdown). A later sample of a drained window is late.
    pub fn drain(&mut self) -> Emitted {
        let mut emitted = Emitted::default();
        self.send(&mut emitted);
        for group in self.metrics.values_mut().flat_map(|m| &mut m.groups) {
            if let Some(&last) = group.windows.keys().next_back() {
                group.closed_through_ms = group.closed_through_ms.max(last);
            }
        }
        self.finish_runs(&mut emitted, true, false);
        emitted
    }

    /// What each view did with its samples so far, in
    /// [`CollectorViews::views`] order.
    pub fn counts(&self) -> &[ViewSampleCounts] {
        &self.counts
    }

    /// Sends every group's taken rows to their runs.
    fn send(&mut self, emitted: &mut Emitted) {
        // No view: no group, nothing to send.
        let Some(compiled) = &self.compiled else {
            return;
        };
        for (name, metric) in &mut self.metrics {
            for group in &mut metric.groups {
                group.send(
                    name,
                    &metric.series,
                    &mut metric.codes,
                    compiled,
                    &self.pool,
                    &mut emitted.failures,
                );
            }
        }
        self.pool.run_until_stalled();
    }

    /// Ends the run of every window its group has closed, with `open` every
    /// open window's run too (the window stays open), and with
    /// `late_runs` every late run; encodes the states, each with the
    /// next number in its state sequence; and evicts the series no open window or
    /// late run holds.
    fn finish_runs(&mut self, emitted: &mut Emitted, late_runs: bool, open: bool) {
        // (metric, group, window end, (run result, sample counts), is a
        // late run).
        let mut closing = Vec::new();
        for (name, metric) in &mut self.metrics {
            for (index, group) in metric.groups.iter_mut().enumerate() {
                // Dropping `run.senders` ends the run's streams.
                for (end, run) in take_closed_windows(&mut group.windows, group.closed_through_ms) {
                    closing.push((name.clone(), index, end, run.finish(), false));
                }
                if open {
                    for (end, run) in std::mem::take(&mut group.windows) {
                        closing.push((name.clone(), index, end, run.finish(), false));
                    }
                }
                if late_runs {
                    for (end, run) in std::mem::take(&mut group.late_runs) {
                        closing.push((name.clone(), index, end, run.finish(), true));
                    }
                }
            }
        }
        if closing.is_empty() {
            return;
        }
        self.pool.run_until_stalled();
        for (name, index, end, (result, sample_counts), late) in &closing {
            let metric = self.metrics.get_mut(name).expect("a closing metric");
            let group = &mut metric.groups[*index];
            let sequences = group.sequences.entry(*end).or_default();
            // One sequence per series of this run, shared by its views.
            let mut of_run: HashMap<u64, u64> = HashMap::new();
            let instance_id = self.instance_id;
            let outcome = result
                .borrow_mut()
                .take()
                .unwrap_or_else(|| {
                    Err(Error::Invalid(
                        "the run did not finish at the window's close".into(),
                    ))
                })
                .and_then(|outputs| {
                    let mut states = Vec::new();
                    let mut state_sequence = |series: &Series| StateSequence {
                        collector_instance_id: instance_id,
                        sequence: *of_run
                            .entry(key_hash(&series.key))
                            .or_insert_with_key(|hash| {
                                let next = sequences.entry(*hash).or_insert(0);
                                *next += 1;
                                *next - 1
                            }),
                    };
                    for (view, batches) in group.views.iter().zip(&outputs) {
                        for batch in batches {
                            encode(
                                view,
                                batch,
                                *end,
                                group.width_ms,
                                &metric.series,
                                sample_counts.as_deref(),
                                &mut state_sequence,
                                &mut states,
                            )?;
                        }
                    }
                    Ok(states)
                });
            match outcome {
                Ok(states) if *late => emitted.late_states.extend(states),
                Ok(states) => emitted.states.extend(states),
                Err(error) => emitted
                    .failures
                    .push(format!("{name}, window ending {end}: {error}")),
            }
        }
        for (name, ..) in &closing {
            if let Some(metric) = self.metrics.get_mut(name) {
                metric.evict_closed_series();
                for group in &mut metric.groups {
                    group.forget_past_retention();
                }
            }
        }
    }
}

impl SourceMetric {
    /// `obs`'s series id, interning the series on its first point.
    fn intern(&mut self, obs: &Observation) -> u32 {
        self.intern_labels(&obs.resource_labels, &obs.labels, &obs.source)
    }

    /// `point`'s series id: by its identity bytes if seen before (the map
    /// compares the bytes, so a hash collision is no match), else as
    /// [`Self::intern`] of its decoded labels, remembering the identity.
    fn intern_point(&mut self, point: &ScalarPoint<'_>) -> u32 {
        if let Some(&id) = self.by_identity.get(point.identity) {
            return id;
        }
        let id = self.intern_labels(point.resource_labels, &point.labels(), point.source);
        self.by_identity.insert(point.identity.into(), id);
        id
    }

    /// The series id of these labels, interning the series on first sight.
    fn intern_labels(
        &mut self,
        resource_labels: &[KeyValue],
        labels: &[KeyValue],
        source: &Arc<SourceDescriptor>,
    ) -> u32 {
        let prometheus_labels =
            prometheus_labels(resource_labels, labels, &self.promote_resource_attributes);
        write_series_key(&mut self.key, &[], &prometheus_labels, &[]);
        if let Some(&id) = self.ids.get(self.key.as_str()) {
            return id;
        }
        let id = self.free_ids.pop().unwrap_or(self.series.len() as u32);
        let series = Series {
            key: self.key.clone(),
            identity: id.to_string().into(),
            resource_labels: resource_labels.to_vec(),
            labels: labels.to_vec(),
            prometheus_labels,
            source: Arc::clone(source),
            last_window_end_ms: 0,
        };
        match self.series.get_mut(id as usize) {
            Some(slot) => *slot = Some(series),
            None => self.series.push(Some(series)),
        }
        self.ids.insert(self.key.clone(), id);
        id
    }

    /// Evicts every series absent for a whole window: the window after its
    /// last one, of the widest group, has closed in every group. A series
    /// seen in every window is never evicted, so it is interned once, even
    /// when its next sample comes in a later request than the one that
    /// closes its window. None while a late run is open, which may hold any
    /// series.
    fn evict_closed_series(&mut self) {
        if self.groups.iter().any(|g| !g.late_runs.is_empty()) {
            return;
        }
        let closed_through_ms = self
            .groups
            .iter()
            .map(|g| g.closed_through_ms)
            .min()
            .unwrap_or(0);
        let widest_ms = self.groups.iter().map(|g| g.width_ms).max().unwrap_or(0);
        let evicted = self.free_ids.len();
        for (id, slot) in self.series.iter_mut().enumerate() {
            if slot
                .as_ref()
                .is_some_and(|s| s.last_window_end_ms + widest_ms <= closed_through_ms)
            {
                let series = slot.take().expect("checked");
                self.ids.remove(&series.key);
                self.free_ids.push(id as u32);
            }
        }
        if self.free_ids.len() > evicted {
            // Before an evicted id is reused.
            let series = &self.series;
            self.by_identity
                .retain(|_, id| series[*id as usize].is_some());
        }
    }
}

impl RefreshGroup {
    fn new(width_ms: u64, retention_ms: u64, accepted_values_key: String) -> Self {
        Self {
            width_ms,
            retention_ms,
            accepted_values_key,
            roots: Vec::new(),
            views: Vec::new(),
            scan_nodes: Vec::new(),
            scans: Vec::new(),
            closed_through_ms: 0,
            windows: BTreeMap::new(),
            late_runs: BTreeMap::new(),
            sequences: BTreeMap::new(),
            rows: Vec::new(),
            late_rows: Vec::new(),
        }
    }

    /// Adds `view` (node of `dag`), and its `Scan` unless another view of
    /// the group reads the same `Scan` node (a node feeding several roots is
    /// read once).
    fn add(
        &mut self,
        index: usize,
        view: &CollectorView,
        dag: &PhysicalASAPDAG,
        compiled: &CompiledPhysicalDAG,
    ) -> Result<(), Error> {
        let sketch_type = match view.summary {
            SummaryFamily::Sketch(sketch @ (SketchAlgorithm::DDSketch | SketchAlgorithm::KLL)) => {
                SKETCH_TYPES
                    .iter()
                    .find(|spec| spec.algorithm == sketch)
                    .expect("the loader accepts only SKETCH_TYPES sketches")
                    .sketch_type
            }
            // The loader accepts only the capabilities' `exact_accumulators`.
            SummaryFamily::Exact(_) => SketchType::Exact,
            other => {
                return Err(Error::Invalid(format!(
                    "node {}: the collector does not encode {other:?} states",
                    view.identity.node_id
                )))
            }
        };
        let node = dag
            .nodes
            .iter()
            .find(|n| n.id as u64 == view.identity.node_id)
            .expect("a loaded view is a node of the DAG");
        let Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
            summary_type,
            input,
            ..
        }) = &node.payload
        else {
            unreachable!("a loaded view is a SummaryTumblingWindowChain");
        };
        let value_checker =
            create_planner_accumulator(summary_type, node.parameters.as_ref(), input)
                .map_err(|e| Error::Invalid(format!("node {}: {e}", view.identity.node_id)))?;
        self.roots.push(view.identity.node_id);
        self.views.push(GroupView {
            index,
            identity: Arc::clone(&view.identity),
            output_metric_name: view.output_metric_name.clone(),
            summary: view.summary,
            sketch_type,
            value_checker,
        });
        if self.scan_nodes.contains(&view.scan_node) {
            return Ok(());
        }
        self.scan_nodes.push(view.scan_node);
        let schema = compiled.output_schema(view.scan_node as u64)?;
        match self.scans.iter_mut().find(|slot| slot.schema == schema) {
            Some(slot) => slot.readers += 1,
            None => self.scans.push(ScanSlot {
                columns: scan_columns(&schema)?,
                schema,
                readers: 1,
            }),
        }
        Ok(())
    }

    /// Whether the group's views take `value`; a value one refuses would
    /// fail the window's whole run, which the group's views share. The views
    /// of a group have one [`accepted_values_key`], so they all take or all refuse
    /// it, and a value only a DDSketch refuses (e.g. `5e-324`) still
    /// reaches a `Sum` or KLL view of the same metric, in its own group.
    fn takes(&self, value: f64) -> bool {
        self.views
            .iter()
            .all(|view| view.value_checker.validate_single_input(value).is_ok())
    }

    /// Whether a sample at `ts` is on time; an on-time sample closes every
    /// window ending before its own window starts (the rule of
    /// `WindowState::window_for`).
    fn admit(&mut self, ts: u64) -> bool {
        if ts <= self.closed_through_ms {
            return false;
        }
        let start = window_end_ms(ts, self.width_ms) - self.width_ms;
        self.closed_through_ms = self.closed_through_ms.max(start);
        true
    }

    /// Whether the window of a late sample at `ts` is within retention:
    /// it ends after the group's newest window end (the window after
    /// `closed_through_ms`) less `retention_ms`, so ASAPQuery-backend still
    /// keeps it.
    fn retains(&self, ts: u64) -> bool {
        window_end_ms(ts, self.width_ms) + self.retention_ms
            > self.closed_through_ms + self.width_ms
    }

    /// Forgets the sequences of windows past retention: no late state of
    /// them is sent any more.
    fn forget_past_retention(&mut self) {
        let newest_end = self.closed_through_ms + self.width_ms;
        self.sequences
            .retain(|&end, _| end + self.retention_ms > newest_end);
    }

    /// Sends the rows taken since the last flush to the runs of their
    /// windows, and the late rows to their windows' late runs, one
    /// batch per window and `Scan` schema, opening runs as needed. A window
    /// whose run cannot start, or whose batch cannot be built, is reported
    /// in `failures` and its rows dropped.
    fn send(
        &mut self,
        metric: &str,
        series: &[Option<Series>],
        codes: &mut Vec<u32>,
        compiled: &CompiledPhysicalDAG,
        pool: &LocalPool,
        failures: &mut Vec<String>,
    ) {
        for late in [false, true] {
            let (rows, runs) = if late {
                (&mut self.late_rows, &mut self.late_runs)
            } else {
                (&mut self.rows, &mut self.windows)
            };
            if rows.is_empty() {
                continue;
            }
            let rows = std::mem::take(rows);
            // Taken out while `send_window` reads the rest of the group.
            let mut runs = std::mem::take(runs);
            let width = self.width_ms;
            let first_end = window_end_ms(rows[0].1, width);
            // Usually every row of a flush is in one window.
            let windows: Vec<(u64, Vec<Row>)> =
                if rows.iter().all(|r| window_end_ms(r.1, width) == first_end) {
                    vec![(first_end, rows)]
                } else {
                    let mut by_window: BTreeMap<u64, Vec<Row>> = BTreeMap::new();
                    for row in rows {
                        by_window
                            .entry(window_end_ms(row.1, width))
                            .or_default()
                            .push(row);
                    }
                    by_window.into_iter().collect()
                };
            for (end, rows) in windows {
                if let Err(error) =
                    self.send_window(&mut runs, end, &rows, series, codes, compiled, pool)
                {
                    failures.push(format!("{metric}, window ending {end}: {error}"));
                }
            }
            if late {
                self.late_runs = runs;
            } else {
                self.windows = runs;
            }
        }
    }

    /// Sends `rows`, all of the window ending at `end`, to its run in
    /// `runs` (the group's windows or late runs), opening it if needed.
    #[allow(clippy::too_many_arguments)]
    fn send_window(
        &self,
        runs: &mut BTreeMap<u64, WindowRun>,
        end: u64,
        rows: &[Row],
        series: &[Option<Series>],
        codes: &mut Vec<u32>,
        compiled: &CompiledPhysicalDAG,
        pool: &LocalPool,
    ) -> Result<(), Error> {
        let run = match runs.entry(end) {
            Entry::Occupied(run) => run.into_mut(),
            Entry::Vacant(slot) => slot.insert(self.open(end, compiled, pool)?),
        };
        if let Some(counts) = &mut run.sample_counts {
            for &(id, _, _) in rows {
                let id = id as usize;
                if counts.len() <= id {
                    counts.resize(id + 1, 0);
                }
                counts[id] += 1;
            }
        }
        let columns = TextColumns::new(rows, codes);
        for (slot, senders) in self.scans.iter().zip(&run.senders) {
            let batch = slot.batch(rows, &columns, series)?;
            for sender in senders {
                // A run that failed dropped its stream; its error surfaces
                // when the window closes.
                let _ = sender.unbounded_send(batch.clone());
            }
        }
        Ok(())
    }

    /// Starts the ingestion run of the window ending at `end`.
    fn open(
        &self,
        end: u64,
        compiled: &CompiledPhysicalDAG,
        pool: &LocalPool,
    ) -> Result<WindowRun, Error> {
        let mut senders = Vec::with_capacity(self.scans.len());
        let mut receivers = Vec::new();
        for slot in &self.scans {
            let mut slot_senders = Vec::with_capacity(slot.readers);
            for _ in 0..slot.readers {
                let (sender, receiver) = unbounded();
                slot_senders.push(sender);
                receivers.push((slot.schema.clone(), receiver));
            }
            senders.push(slot_senders);
        }
        let context = RunContext::new(
            Scope::Ingestion {
                window_start_ms: (end - self.width_ms) as i64,
                window_end_ms: end as i64,
            },
            Limits {
                max_bytes: RUN_MEMORY_LIMIT_BYTES,
            },
        )?;
        // The executor takes its store as `Arc<dyn DataStore>`; this one is
        // read on this thread only.
        #[allow(clippy::arc_with_non_send_sync)]
        let store: Arc<dyn DataStore> = Arc::new(WindowStore {
            receivers: RefCell::new(receivers),
        });
        let instance = compiled.instantiate(store)?;
        let roots = self.roots.clone();
        let result: RunResult = Rc::default();
        let finished = Rc::clone(&result);
        pool.spawner()
            .spawn_local(async move {
                let run = async { instance.execute_ingestion(&roots, context)?.await };
                *finished.borrow_mut() = Some(run.await);
            })
            .map_err(|e| Error::Invalid(format!("cannot start a window's run: {e}")))?;
        let counts_samples = self
            .views
            .iter()
            .any(|view| matches!(view.summary, SummaryFamily::Exact(_)));
        Ok(WindowRun {
            senders,
            result,
            sample_counts: counts_samples.then(Vec::new),
        })
    }
}

impl WindowRun {
    /// Ends the run's input (dropping its streams), keeping what its states
    /// are encoded with: its outcome and its sample counts.
    fn finish(self) -> (RunResult, Option<Vec<u64>>) {
        (self.result, self.sample_counts)
    }
}

/// The dictionary keys every text column of one window's batch shares: each
/// row's code, the index of its series among the batch's distinct series in
/// first-appearance order.
struct TextColumns {
    keys: UInt32Array,
    /// The batch's distinct series ids, by code.
    distinct: Vec<u32>,
}

impl TextColumns {
    /// `codes` is scratch indexed by series id, `u32::MAX` outside a call.
    fn new(rows: &[Row], codes: &mut Vec<u32>) -> Self {
        let mut distinct = Vec::new();
        let keys = rows
            .iter()
            .map(|&(id, _, _)| {
                let id = id as usize;
                if codes.len() <= id {
                    codes.resize(id + 1, u32::MAX);
                }
                if codes[id] == u32::MAX {
                    codes[id] = distinct.len() as u32;
                    distinct.push(id as u32);
                }
                codes[id]
            })
            .collect();
        for &id in &distinct {
            codes[id as usize] = u32::MAX;
        }
        Self { keys, distinct }
    }

    /// A text column: one value per distinct series.
    fn column<'a>(&self, values: impl Iterator<Item = &'a str>) -> Result<ArrayRef, Error> {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(values));
        Ok(Arc::new(
            DictionaryArray::<UInt32Type>::try_new(self.keys.clone(), values)
                .map_err(|e| Error::Invalid(e.to_string()))?,
        ))
    }
}

/// How a batch fills each column of a `Scan` `schema`: its time index, its
/// sample value, the series identity, and labels (text).
fn scan_columns(schema: &SchemaRef) -> Result<Vec<ScanColumn>, Error> {
    let value = resolve_column_ref(&ColumnRef::SampleValue, schema)
        .map_err(|e| Error::Invalid(format!("a collector view's Scan: {e}")))?;
    let plain = |i: usize, dtype: DataType| schema.fields[i].dtype == FieldDataType::Plain(dtype);
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            Ok(
                if Some(i) == schema.time_index && plain(i, DataType::Timestamp) {
                    ScanColumn::Timestamp
                } else if i == value && plain(i, DataType::Float64) {
                    ScanColumn::Value
                } else if field.name == PROMQL_SERIES_IDENTITY && plain(i, DataType::Utf8) {
                    ScanColumn::Identity
                } else if plain(i, DataType::Utf8) {
                    ScanColumn::Label(field.name.clone())
                } else {
                    return Err(Error::Invalid(format!(
                        "a collector view's Scan column {:?} is not a timestamp, a float64 value, \
                     the series identity or a label",
                        field.name
                    )));
                },
            )
        })
        .collect()
}

impl ScanSlot {
    /// `rows` in this slot's schema, text columns keyed by `text`.
    fn batch(
        &self,
        rows: &[Row],
        text: &TextColumns,
        series: &[Option<Series>],
    ) -> Result<Batch, Error> {
        let series_of = |code: &u32| series[*code as usize].as_ref().expect("a live series");
        let columns = self
            .columns
            .iter()
            .map(|column| {
                let array: ArrayRef = match column {
                    ScanColumn::Timestamp => Arc::new(TimestampMillisecondArray::from_iter_values(
                        rows.iter().map(|r| r.1 as i64),
                    )),
                    ScanColumn::Value => {
                        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2)))
                    }
                    ScanColumn::Identity => {
                        text.column(text.distinct.iter().map(|id| &*series_of(id).identity))?
                    }
                    ScanColumn::Label(name) => text.column(text.distinct.iter().map(|id| {
                        series_of(id)
                            .prometheus_labels
                            .iter()
                            .find(|kv| kv.key == *name)
                            .map_or("", |kv| kv.value.as_str())
                    }))?,
                };
                Ok(BatchColumn::Plain(array))
            })
            .collect::<Result<_, Error>>()?;
        Batch::try_from_columns(self.schema.clone(), columns)
    }
}

/// Appends one envelope per row of `batch`, a run's output for `view` of
/// the window ending at `end_ms`: the row's state ([`state_bytes`]), under
/// the view's identity and name, with its series' attributes.
/// `sample_counts` are the run's, by series id.
#[allow(clippy::too_many_arguments)]
fn encode(
    view: &GroupView,
    batch: &Batch,
    end_ms: u64,
    width_ms: u64,
    series: &[Option<Series>],
    sample_counts: Option<&[u64]>,
    state_sequence: &mut impl FnMut(&Series) -> StateSequence,
    out: &mut Vec<StateEnvelope>,
) -> Result<(), Error> {
    let fields = &batch.schema().fields;
    let state = fields
        .iter()
        .position(|f| !f.is_plain())
        .and_then(|i| Some((i, batch.state_column(i)?)))
        .ok_or_else(|| Error::Invalid("a collector view's output has no state column".into()))?;
    let identity = fields
        .iter()
        .position(|f| f.name == PROMQL_SERIES_IDENTITY)
        .ok_or_else(|| Error::Invalid("a collector view's output has no series identity".into()))?;
    let indices = batch.column(state.0).as_primitive::<UInt32Type>();
    let identities = batch.column(identity).as_dictionary::<UInt32Type>();
    let texts = identities.values().as_string::<i32>();
    for row in 0..batch.num_rows() {
        let text = texts.value(identities.keys().value(row) as usize);
        let id = text
            .parse::<usize>()
            .ok()
            .filter(|&id| series.get(id).is_some_and(Option::is_some))
            .ok_or_else(|| Error::Invalid(format!("an unknown series identity {text:?}")))?;
        let series = series[id].as_ref().expect("checked");
        let (payload, count) = state_bytes(view.summary, state.1, indices.value(row) as usize)?;
        let count = count.unwrap_or_else(|| {
            sample_counts
                .and_then(|counts| counts.get(id).copied())
                .unwrap_or(0)
        });
        out.push(StateEnvelope {
            schema_version: 1,
            sketch_type: view.sketch_type,
            view: Some(Arc::clone(&view.identity)),
            resource_labels: series.resource_labels.clone(),
            labels: series.labels.clone(),
            source: Arc::clone(&series.source),
            window_start_ms: end_ms - width_ms,
            window_end_ms: end_ms,
            payload,
            metric_name: view.output_metric_name.clone(),
            count,
            aggregation_temporality: DELTA_TEMPORALITY,
            value: 0.0,
            state_sequence: Some(state_sequence(series)),
        });
    }
    Ok(())
}

/// A series' Prometheus label set (without `__name__`) from its resource
/// and point attributes, sorted by name.
fn prometheus_labels(
    resource_labels: &[KeyValue],
    labels: &[KeyValue],
    promote_resource_attributes: &[String],
) -> Vec<KeyValue> {
    fn pairs(kvs: &[KeyValue]) -> impl Iterator<Item = (&str, &str)> {
        kvs.iter().map(|kv| (kv.key.as_str(), kv.value.as_str()))
    }
    ResourceLabels::new(pairs(resource_labels), promote_resource_attributes)
        .series_labels(pairs(labels))
        .into_iter()
        .map(|(key, value)| KeyValue { key, value })
        .collect()
}

/// Which values the summary of `view` (a node of `dag`) takes, as a key:
/// views share a refresh group, and so every sample, only when their keys are
/// equal. An exact accumulator (the loader accepts only those the
/// capabilities' `exact_accumulators` list) takes every value but a stale
/// marker (the executor's one rule for them); any other summary takes what
/// its type and parameters take (a DDSketch's range depends on its α).
fn accepted_values_key(view: &CollectorView, dag: &PhysicalASAPDAG) -> String {
    if let SummaryFamily::Exact(_) = view.summary {
        return "exact accumulator".to_string();
    }
    let node = dag
        .nodes
        .iter()
        .find(|n| n.id as u64 == view.identity.node_id)
        .expect("a loaded view is a node of the DAG");
    match &node.payload {
        Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { summary_type, .. }) => {
            format!("{summary_type:?} {:?}", node.parameters)
        }
        other => format!("{other:?}"),
    }
}

/// A hash of a series key, stable within the process, naming the
/// series across id reuse.
fn key_hash(key: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

/// A random collector instance id: the process's randomly keyed hasher over the
/// wall clock and the process id.
fn random_instance_id() -> u64 {
    use std::hash::BuildHasher;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    std::collections::hash_map::RandomState::new().hash_one((now, std::process::id()))
}

/// State `index` of `states` as the bytes the collector sends, and the
/// samples it holds when the state counts them: a sketch's ASAPv1 bytes and
/// count; for an exact state, its header ([`frame_exact_state`]) then its
/// view layout (`StateColumn::view_bytes`,
/// the bytes ASAPQuery-backend stores the state as), and `None`.
fn state_bytes(
    summary: SummaryFamily,
    states: &StateColumn,
    index: usize,
) -> Result<(Vec<u8>, Option<u64>), Error> {
    match summary {
        SummaryFamily::Sketch(sketch) => {
            let (bytes, count) = sketch_state_bytes(sketch, states, index)?;
            Ok((bytes, Some(count)))
        }
        SummaryFamily::Exact(kind) => {
            let bytes = states.view_bytes(index).ok_or_else(|| {
                Error::Invalid(format!("an exact {kind:?} state has no view layout"))
            })?;
            let payload = frame_exact_state(kind, &bytes).ok_or_else(|| {
                Error::Invalid(format!(
                    "the collector does not encode exact {kind:?} states"
                ))
            })?;
            Ok((payload, None))
        }
    }
}

/// State `index` of `states` as ASAPv1 bytes, and the samples it holds.
fn sketch_state_bytes(
    sketch: SketchAlgorithm,
    states: &StateColumn,
    index: usize,
) -> Result<(Vec<u8>, u64), Error> {
    let state = states.state(index);
    let state = state.as_any();
    let not = || Error::Invalid(format!("a {sketch:?} view's state is of another family"));
    let codec = |e: &dyn std::fmt::Display| Error::Invalid(format!("ASAPv1: {e}"));
    match sketch {
        SketchAlgorithm::DDSketch => {
            let sketch = state
                .downcast_ref::<DDSketchAccumulator>()
                .ok_or_else(not)?
                .sketch();
            Ok((
                sketch.to_asapv1().map_err(|e| codec(&e))?,
                sketch.get_count(),
            ))
        }
        SketchAlgorithm::KLL => {
            let sketch = state
                .downcast_ref::<DatasketchesKLLAccumulator>()
                .ok_or_else(not)?
                .sketch();
            Ok((
                sketch.to_asapv1().map_err(|e| codec(&e))?,
                sketch.count() as u64,
            ))
        }
        other => Err(Error::Invalid(format!(
            "a {other:?} view is not encoded by the collector"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation::ObservationValue;
    use asap_executor::sources::InMemoryDataStore;
    use asap_executor::values::Value;
    use asap_sketchlib::DdSketch;
    use asap_types::summary_type::ExactKind;
    use otel_arrow_dfe_otap::pdata::OtapPdata;
    use std::collections::BTreeMap as Map;

    const Q01: &str = include_str!("../../tests/fixtures/collector-views/q01/collector-views.json");
    const Q01_LABELS: &str = include_str!(
        "../../tests/fixtures/collector-views/q01-label-matchers/collector-views.json"
    );
    /// A window end: 2026-01-01T00:00:00Z.
    const T: u64 = 1_767_225_600_000;

    /// Series `i` of `data`: Resource `service.name`, point attributes
    /// `region`, `service` (absent for series 3) and `label_0`.
    fn sample(i: usize, ts: u64, value: f64) -> Observation {
        let mut labels = vec![
            KeyValue::new("region", format!("r{}", i % 3)),
            KeyValue::new("label_0", format!("l{i}")),
        ];
        if i != 3 {
            labels.insert(1, KeyValue::new("service", format!("s{}", i % 2)));
        }
        Observation {
            timestamp_ms: ts,
            metric: "data".into(),
            resource_labels: vec![KeyValue::new("service.name", format!("j{}", i % 2))],
            labels,
            source: Arc::new(SourceDescriptor {
                scope_name: "app.meter".into(),
                unit: "s".into(),
                ..Default::default()
            }),
            value: ObservationValue::float(value),
        }
    }

    /// 6 series over the windows ending at T - 5 s, T and T + 5 s, 8 samples
    /// each per window, out of order within the window, one at its end.
    fn samples() -> Vec<Observation> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut out = Vec::new();
        for end in [T - 5_000, T, T + 5_000] {
            for offset in [3_000, 4_999, 1_000, 2_500, 5_000, 4_000, 10, 2_000] {
                for i in 0..6 {
                    let value = (1.0 + i as f64) * (1.0 - next()).powf(-0.5);
                    out.push(sample(i, end - 5_000 + offset, value));
                }
            }
        }
        out
    }

    /// `samples` through a `ViewExecutor` of `file`, `batch` points per
    /// flush, then drained.
    fn build(file: &str, samples: &[Observation], batch: usize) -> Vec<StateEnvelope> {
        let views = super::super::views_file::parse(file).expect("loads");
        let mut executor = ViewExecutor::new(&views).expect("compiles");
        let mut out = Vec::new();
        for chunk in samples.chunks(batch) {
            for obs in chunk {
                executor.observe(obs);
            }
            out.extend(states(executor.flush()));
        }
        out.extend(states(executor.drain()));
        out
    }

    /// The states of a call that lost no window.
    fn states(emitted: Emitted) -> Vec<StateEnvelope> {
        assert!(emitted.failures.is_empty(), "{:?}", emitted.failures);
        emitted.states
    }

    fn series_key(resource: &[KeyValue], labels: &[KeyValue]) -> String {
        format!("{resource:?}{labels:?}")
    }

    /// Each state by (view node, series, window end).
    fn by_key(states: &[StateEnvelope]) -> Map<(u64, String, u64), &StateEnvelope> {
        states
            .iter()
            .map(|s| {
                let key = series_key(&s.resource_labels, &s.labels);
                let node = s.view.as_ref().unwrap().node_id;
                ((node, key, s.window_end_ms), s)
            })
            .collect()
    }

    /// The backend's build of view `root` of `file`: per window, every
    /// sample of the window in one batch of literal rows, appended to the
    /// executor's in-memory store, and one ingestion run over the compiled
    /// sub-DAG. The series identity is the label map's canonical JSON.
    /// Returns the ASAPv1 state by (series, window end).
    fn executor_build(
        file: &str,
        root: u64,
        samples: &[Observation],
    ) -> Map<(String, u64), Vec<u8>> {
        let views = super::super::views_file::parse(file).expect("loads");
        let view = views
            .views
            .iter()
            .find(|v| v.identity.node_id == root)
            .unwrap();
        let width = view.tumbling_window_width_ms;
        let compiled = compile(&views.dag, &[], &[root]).unwrap();
        let schema = compiled.output_schema(view.scan_node as u64).unwrap();
        let source = Source::TimeSeries {
            metric: view.source_metric.clone(),
        };
        let mut windows: Map<u64, Vec<&Observation>> = Map::new();
        for obs in samples {
            windows
                .entry(window_end_ms(obs.timestamp_ms, width))
                .or_default()
                .push(obs);
        }
        let mut out = Map::new();
        for (end, window) in windows {
            let mut keys = HashMap::new();
            let rows = window
                .iter()
                .map(|obs| {
                    let mut map: Map<&str, &str> = obs
                        .resource_labels
                        .iter()
                        .chain(&obs.labels)
                        .map(|kv| (kv.key.as_str(), kv.value.as_str()))
                        .collect();
                    map.insert("__name__", &obs.metric);
                    let identity = serde_json::to_string(&map).unwrap();
                    keys.insert(
                        identity.clone(),
                        series_key(&obs.resource_labels, &obs.labels),
                    );
                    schema
                        .fields
                        .iter()
                        .map(|field| match field.name.as_str() {
                            "ts" => Value::Timestamp(obs.timestamp_ms as i64),
                            "value" => Value::Float64(obs.value.float),
                            PROMQL_SERIES_IDENTITY => Value::Utf8(identity.as_str().into()),
                            label => Value::Utf8(
                                obs.labels
                                    .iter()
                                    .find(|kv| kv.key == label)
                                    .map_or("", |kv| kv.value.as_str())
                                    .into(),
                            ),
                        })
                        .collect()
                })
                .collect();
            let batch = Batch::try_new(schema.clone(), rows).unwrap();
            let start = (end - width) as i64;
            let mut store = InMemoryDataStore::default()
                .with_appended_raw_data(source.clone(), schema.clone(), None)
                .unwrap();
            store
                .append_raw_data(&source, (start, end as i64), vec![batch])
                .unwrap();
            let instance = compiled.instantiate(Arc::new(store)).unwrap();
            let context = RunContext::new(
                Scope::Ingestion {
                    window_start_ms: start,
                    window_end_ms: end as i64,
                },
                Limits::default(),
            )
            .unwrap();
            let outputs =
                futures::executor::block_on(instance.execute_ingestion(&[root], context).unwrap())
                    .unwrap();
            for batch in &outputs[0] {
                let fields = &batch.schema().fields;
                let state = fields.iter().position(|f| !f.is_plain()).unwrap();
                let id = fields
                    .iter()
                    .position(|f| f.name == PROMQL_SERIES_IDENTITY)
                    .unwrap();
                let states = batch.state_column(state).unwrap();
                let indices = batch.column(state).as_primitive::<UInt32Type>();
                let dict = batch.column(id).as_dictionary::<UInt32Type>();
                let texts = dict.values().as_string::<i32>();
                for row in 0..batch.num_rows() {
                    let text = texts.value(dict.keys().value(row) as usize);
                    let (bytes, _) =
                        state_bytes(view.summary, states, indices.value(row) as usize).unwrap();
                    out.insert((keys[text].clone(), end), bytes);
                }
            }
        }
        out
    }

    /// The states of view `node` in `states`, as `executor_build` keys them.
    fn bytes_of(states: &[StateEnvelope], node: u64) -> Map<(String, u64), Vec<u8>> {
        by_key(states)
            .into_iter()
            .filter(|((n, _, _), _)| *n == node)
            .map(|((_, series, end), s)| ((series, end), s.payload.clone()))
            .collect()
    }

    /// A collector-views file with an empty sub-DAG (the planner pushed
    /// nothing to the collector) starts an executor that takes q01's
    /// samples and builds no state.
    #[test]
    fn an_empty_dag_builds_no_state() {
        let mut file: serde_json::Value = serde_json::from_str(Q01).unwrap();
        file["dag"] = serde_json::json!({
            "nodes": [], "edges": [], "roots": [], "scalar_roots": []
        });
        // No view reads `data`, so it is read raw.
        file["backend_reads_raw"]["data"] = true.into();
        let states = build(&file.to_string(), &samples(), 7);
        assert!(states.is_empty());
    }

    /// q01 (DDSketch α 0.05 per series, 5 s windows over `data`): each
    /// series' window becomes one state under the view's identity and name,
    /// with the series' Resource, attributes and scope, the window
    /// `(end - 5 s, end]` and its sample count.
    #[test]
    fn q01_view_builds_ddsketch_states_on_the_executor() {
        let samples = samples();
        let states = build(Q01, &samples, 7);
        let views = super::super::views_file::parse(Q01).unwrap();
        // 6 series x 3 windows.
        assert_eq!(states.len(), 18);
        let state = by_key(&states)[&(
            1,
            series_key(&samples[0].resource_labels, &samples[0].labels),
            T,
        )];
        assert_eq!(state.view, Some(Arc::clone(&views.views[0].identity)));
        assert_eq!(state.metric_name, "data.asap_view.1");
        assert_eq!(state.sketch_type, SketchType::DDSketch);
        assert_eq!((state.window_start_ms, state.window_end_ms), (T - 5_000, T));
        assert_eq!(state.resource_labels, samples[0].resource_labels);
        assert_eq!(state.labels, samples[0].labels);
        assert_eq!(state.source, samples[0].source);
        assert_eq!(state.aggregation_temporality, 1);
        assert_eq!(state.count, 8);
        let sketch = DdSketch::from_asapv1(&state.payload).expect("ASAPv1 DDSketch");
        assert_eq!(sketch.get_count(), 8);
    }

    /// The states are byte-for-byte the executor's own build of the same
    /// samples, whatever the batching: one batch per window, as the backend
    /// builds, or 1, 7 or 100 points per flush here.
    #[test]
    fn states_are_the_executors_own_build() {
        let samples = samples();
        let reference = executor_build(Q01, 1, &samples);
        assert_eq!(reference.len(), 18);
        for batch in [1, 7, 100] {
            assert_eq!(
                bytes_of(&build(Q01, &samples, batch), 1),
                reference,
                "{batch} per flush"
            );
        }
    }

    /// The answers equal `asap_sketches`' (DDSketch α 0.05, 5 s tumbling) on
    /// the same samples: the count and the 0.5, 0.9 and 0.99 quantiles of
    /// every series' window.
    #[test]
    fn answers_equal_the_asap_sketches_path() {
        use crate::config::{AggregationMode, PrecomputeConfig, WindowSpec};
        use crate::precompute::{Precompute, PrecomputeImpl};
        use crate::sketches::ddsketch::{DDSketchObserver, DDSketchWrapper};

        let samples = samples();
        let views = build(Q01, &samples, 7);
        let config = PrecomputeConfig {
            sketch_type: SketchType::DDSketch,
            mode: AggregationMode::Tumbling,
            window: WindowSpec {
                size: std::time::Duration::from_millis(5_000),
                ..Default::default()
            },
            ..Default::default()
        };
        let sketches = PrecomputeImpl::new(
            Some(config),
            Some(Box::new(|| Box::new(DDSketchWrapper::new(0.05)))),
            Some(Box::new(DDSketchObserver)),
        );
        for obs in &samples {
            sketches.observe(obs).unwrap();
        }
        let legacy = sketches.drain();
        assert_eq!(legacy.len(), views.len());
        let legacy: Map<(String, u64), &StateEnvelope> = legacy
            .iter()
            .map(|s| {
                (
                    (series_key(&s.resource_labels, &s.labels), s.window_end_ms),
                    s,
                )
            })
            .collect();
        for ((_, series, end), state) in by_key(&views) {
            let other = legacy[&(series.clone(), end)];
            assert_eq!(state.count, other.count);
            let a = DdSketch::from_asapv1(&state.payload).unwrap();
            let b = DdSketch::from_asapv1(&other.payload).unwrap();
            assert_eq!(a.get_count(), b.get_count());
            for q in [0.5, 0.9, 0.99] {
                assert_eq!(
                    a.get_value_at_quantile(q),
                    b.get_value_at_quantile(q),
                    "{series} {end} q{q}"
                );
            }
        }
    }

    /// q01 with its view's DDSketch replaced by KLL k = 200.
    fn kll_q01() -> String {
        let mut file: serde_json::Value = serde_json::from_str(Q01).unwrap();
        let chain = &mut file["dag"]["nodes"][1];
        chain["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
            serde_json::json!({"Sketch": "KLL"});
        chain["parameters"] = serde_json::json!({"Kll": {"k": 200}});
        chain["output_schema"]["fields"][1]["dtype"] = serde_json::json!({"Sketch": "KLL"});
        file.to_string()
    }

    /// `samples()` with the samples of the window ending at T at offset 10
    /// (one per series) held back and sent after every other sample, when
    /// that window has closed but is within the 60 s retention: the window
    /// states, and the late states, all of window T with a count of 1.
    fn build_with_late(file: &str) -> (Vec<StateEnvelope>, Vec<StateEnvelope>) {
        let (late, on_time): (Vec<Observation>, Vec<Observation>) = samples()
            .into_iter()
            .partition(|obs| obs.timestamp_ms == T - 5_000 + 10);
        assert_eq!(late.len(), 6);
        let views = super::super::views_file::parse(file).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let mut windows = Vec::new();
        for chunk in on_time.chunks(7) {
            for obs in chunk {
                executor.observe(obs);
            }
            let emitted = executor.flush();
            assert!(emitted.late_states.is_empty());
            windows.extend(states(emitted));
        }
        for obs in &late {
            executor.observe(obs);
        }
        let emitted = executor.flush();
        assert!(
            emitted.late_states.is_empty(),
            "a flush keeps late runs open"
        );
        windows.extend(states(emitted));
        let emitted = executor.drain();
        let late_states = emitted.late_states.clone();
        windows.extend(states(emitted));
        assert_eq!(
            executor.counts(),
            [ViewSampleCounts {
                folded: 6 * 8 * 3,
                beyond_retention: 0,
                rejected: 0
            }]
        );
        assert_eq!(late_states.len(), 6, "one per series");
        let by_window = by_key(&windows);
        for late_state in &late_states {
            let key = (
                1,
                series_key(&late_state.resource_labels, &late_state.labels),
                late_state.window_end_ms,
            );
            let window = by_window[&key];
            assert_eq!(late_state.window_end_ms, T);
            assert_eq!(late_state.count, 1);
            assert_eq!(window.count, 7);
            // Emitted exactly as the window's own state.
            assert_eq!(
                (
                    &late_state.view,
                    &late_state.metric_name,
                    late_state.sketch_type,
                    late_state.window_start_ms,
                    &late_state.source,
                    late_state.aggregation_temporality,
                ),
                (
                    &window.view,
                    &window.metric_name,
                    window.sketch_type,
                    window.window_start_ms,
                    &window.source,
                    window.aggregation_temporality,
                )
            );
        }
        (windows, late_states)
    }

    /// A late DDSketch sample within retention: the window's state merged
    /// with its late state is byte-for-byte the state of all the window's
    /// samples on time.
    #[test]
    fn ddsketch_late_state_merges_into_the_on_time_state() {
        let on_time = by_key(&build(Q01, &samples(), 7))
            .into_iter()
            .map(|(key, s)| (key, s.payload.clone()))
            .collect::<Map<_, _>>();
        let (windows, late_states) = build_with_late(Q01);
        let mut merged: Map<_, DdSketch> = by_key(&windows)
            .into_iter()
            .map(|(key, s)| (key, DdSketch::from_asapv1(&s.payload).unwrap()))
            .collect();
        for (key, late_state) in by_key(&late_states) {
            let late_state = DdSketch::from_asapv1(&late_state.payload).unwrap();
            merged.get_mut(&key).unwrap().merge(&late_state).unwrap();
        }
        let merged: Map<_, Vec<u8>> = merged
            .into_iter()
            .map(|(key, sketch)| (key, sketch.to_asapv1().unwrap()))
            .collect();
        assert_eq!(merged, on_time);
    }

    /// A late KLL sample within retention: the window's state merged with
    /// its late state answers every quantile within KLL k = 200's rank
    /// error (1.65 %) of the state of all the window's samples on time.
    #[test]
    fn kll_late_state_merges_into_the_on_time_state() {
        use asap_sketchlib::Kll;
        let file = kll_q01();
        let on_time = build(&file, &samples(), 7);
        let on_time = by_key(&on_time);
        let (windows, late_states) = build_with_late(&file);
        let mut merged: Map<_, Kll> = by_key(&windows)
            .into_iter()
            .map(|(key, s)| (key, Kll::from_asapv1(&s.payload).unwrap()))
            .collect();
        for (key, late_state) in by_key(&late_states) {
            merged
                .get_mut(&key)
                .unwrap()
                .merge(&Kll::from_asapv1(&late_state.payload).unwrap());
        }
        assert_eq!(merged.len(), on_time.len());
        for (key, sketch) in &merged {
            let reference: Kll = Kll::from_asapv1(&on_time[key].payload).unwrap();
            assert_eq!(sketch.count(), reference.count(), "{key:?}");
            let n = reference.count() as f64;
            for q in [0.1, 0.25, 0.5, 0.75, 0.9, 0.99] {
                let error = (reference.rank(sketch.quantile(q)) as f64
                    - reference.rank(reference.quantile(q)) as f64)
                    .abs()
                    / n;
                assert!(error <= 0.0165, "{key:?} q{q}: rank error {error}");
            }
        }
    }

    /// `samples()` with window T's offset-10 samples held back as in
    /// [`build_with_late`], through an executor of instance id 7 that also emits
    /// its open windows after every third flush: every state, open-window
    /// emissions, closes and late states alike, by (view, series, window),
    /// in emission order.
    fn build_open_with_late(file: &str) -> Map<(u64, String, u64), Vec<StateEnvelope>> {
        let (late, on_time): (Vec<Observation>, Vec<Observation>) = samples()
            .into_iter()
            .partition(|obs| obs.timestamp_ms == T - 5_000 + 10);
        let views = super::super::views_file::parse(file).unwrap();
        let mut executor = ViewExecutor::with_instance_id(&views, 7).unwrap();
        let mut all = Vec::new();
        for (i, chunk) in on_time.chunks(7).enumerate() {
            for obs in chunk {
                executor.observe(obs);
            }
            all.extend(states(executor.flush()));
            if i % 3 == 2 {
                all.extend(states(executor.emit_open()));
            }
        }
        for obs in &late {
            executor.observe(obs);
        }
        all.extend(states(executor.flush()));
        let emitted = executor.drain();
        all.extend(emitted.late_states.clone());
        all.extend(states(emitted));
        let mut by_state_sequence: Map<(u64, String, u64), Vec<StateEnvelope>> = Map::new();
        for state in all {
            let key = (
                state.view.as_ref().unwrap().node_id,
                series_key(&state.resource_labels, &state.labels),
                state.window_end_ms,
            );
            by_state_sequence.entry(key).or_default().push(state);
        }
        for (key, states) in &by_state_sequence {
            let sequences: Vec<u64> = states
                .iter()
                .map(|s| {
                    let state_sequence =
                        s.state_sequence.expect("a view state has a state sequence");
                    assert_eq!(state_sequence.collector_instance_id, 7);
                    state_sequence.sequence
                })
                .collect();
            assert_eq!(
                sequences,
                (0..states.len() as u64).collect::<Vec<_>>(),
                "{key:?}: a full, then deltas in order"
            );
        }
        assert!(
            by_state_sequence.values().any(|states| states.len() >= 3),
            "some windows are emitted open, at close and corrected"
        );
        by_state_sequence
    }

    /// DDSketch: a window's full and its deltas (open-window emissions, the
    /// close, a late state) merged in order are byte-for-byte the state the
    /// same samples give emitted once at close.
    #[test]
    fn ddsketch_full_and_deltas_equal_the_at_close_state() {
        let at_close = by_key(&build(Q01, &samples(), 7))
            .into_iter()
            .map(|(key, s)| (key, s.payload.clone()))
            .collect::<Map<_, _>>();
        let merged: Map<_, Vec<u8>> = build_open_with_late(Q01)
            .into_iter()
            .map(|(key, states)| {
                let mut sketch = DdSketch::from_asapv1(&states[0].payload).unwrap();
                for delta in &states[1..] {
                    sketch
                        .merge(&DdSketch::from_asapv1(&delta.payload).unwrap())
                        .unwrap();
                }
                (key, sketch.to_asapv1().unwrap())
            })
            .collect();
        assert_eq!(merged, at_close);
    }

    /// KLL: a window's full and its deltas merged answer every quantile
    /// within KLL k = 200's rank error (1.65 %) of the at-close state.
    #[test]
    fn kll_full_and_deltas_are_within_the_bound_of_the_at_close_state() {
        use asap_sketchlib::Kll;
        let file = kll_q01();
        let at_close = build(&file, &samples(), 7);
        let at_close = by_key(&at_close);
        let merged = build_open_with_late(&file);
        assert_eq!(merged.len(), at_close.len());
        for (key, states) in &merged {
            let mut sketch: Kll = Kll::from_asapv1(&states[0].payload).unwrap();
            for delta in &states[1..] {
                sketch.merge(&Kll::from_asapv1(&delta.payload).unwrap());
            }
            let reference: Kll = Kll::from_asapv1(&at_close[key].payload).unwrap();
            assert_eq!(sketch.count(), reference.count(), "{key:?}");
            let n = reference.count() as f64;
            for q in [0.1, 0.25, 0.5, 0.75, 0.9, 0.99] {
                let error = (reference.rank(sketch.quantile(q)) as f64
                    - reference.rank(reference.quantile(q)) as f64)
                    .abs()
                    / n;
                assert!(error <= 0.0165, "{key:?} q{q}: rank error {error}");
            }
        }
    }

    /// Two late states of one series' window with equal bytes (two late
    /// samples of equal value, sent at two ticks) are two records: deltas
    /// 1 on base 0 and 2 on base 1.
    #[test]
    fn late_states_with_equal_bytes_have_distinct_sequences() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::with_instance_id(&views, 3).unwrap();
        executor.observe(&sample(0, T - 3_000, 1.0));
        executor.observe(&sample(0, T + 2_000, 1.0));
        let emitted = states(executor.flush());
        assert_eq!(emitted.len(), 1, "window T closes");
        assert_eq!(
            emitted[0].state_sequence,
            Some(StateSequence {
                collector_instance_id: 3,
                sequence: 0
            })
        );
        let mut late_states = Vec::new();
        for _ in 0..2 {
            executor.observe(&sample(0, T - 1_000, 4.0));
            executor.flush();
            // The clock at T: closes no further window, only late states.
            let emitted = executor.close_idle(T);
            late_states.extend(emitted.late_states);
        }
        assert_eq!(late_states.len(), 2);
        assert_eq!(late_states[0].payload, late_states[1].payload);
        let sequences: Vec<u64> = late_states
            .iter()
            .map(|c| c.state_sequence.unwrap().sequence)
            .collect();
        assert_eq!(sequences, [1, 2], "two deltas, on 0 and on 1");
    }

    /// A restarted collector (a new executor, so a new instance id) starts its own
    /// state sequence of a window the previous one already emitted: a full, 0.
    #[test]
    fn a_restart_starts_each_window_with_a_full_of_a_new_instance_id() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut before = ViewExecutor::with_instance_id(&views, 1).unwrap();
        before.observe(&sample(0, T - 3_000, 1.0));
        let first = states(before.emit_open());
        assert_eq!(first[0].state_sequence.unwrap().sequence, 0);
        before.observe(&sample(0, T - 2_000, 2.0));
        assert_eq!(
            states(before.emit_open())[0]
                .state_sequence
                .unwrap()
                .sequence,
            1
        );
        let mut after = ViewExecutor::new(&views).unwrap();
        after.observe(&sample(0, T - 1_000, 3.0));
        let restarted = states(after.drain());
        let state_sequence = restarted[0].state_sequence.unwrap();
        assert_ne!(
            state_sequence.collector_instance_id,
            first[0].state_sequence.unwrap().collector_instance_id
        );
        assert_eq!(state_sequence.sequence, 0);
        assert_eq!(restarted[0].window_end_ms, T);
    }

    /// An open-window emission keeps the window open: its later samples are
    /// on time and are emitted at its close as a delta on the open one; an
    /// emission with no new sample sends nothing.
    #[test]
    fn open_window_emission_keeps_the_window_open() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::with_instance_id(&views, 5).unwrap();
        executor.observe(&sample(0, T - 4_000, 1.0));
        let open = states(executor.emit_open());
        assert_eq!((open.len(), open[0].count), (1, 1));
        assert!(states(executor.emit_open()).is_empty(), "nothing new");
        executor.observe(&sample(0, T - 1_000, 2.0));
        let emitted = executor.drain();
        assert!(emitted.late_states.is_empty(), "on time, not a late state");
        let emitted = states(emitted);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].count, 1);
        assert_eq!(emitted[0].state_sequence.unwrap().sequence, 1);
    }

    /// Out of order within an open window is on time. A sample of a window a
    /// later sample, the idle close or a drain closed is late: within the
    /// view's 60 s retention (counted back from the group's newest window)
    /// it goes to a late state, sent at the next idle close or drain, not at
    /// a flush; beyond it, it is dropped and counted.
    #[test]
    fn late_samples_beyond_retention_are_dropped_and_counted() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let ends = |states: &[StateEnvelope]| {
            states
                .iter()
                .map(|s| (s.window_end_ms, s.count))
                .collect::<Vec<_>>()
        };
        for (ts, value) in [(T - 1_000, 1.0), (T - 4_000, 2.0), (T, 3.0)] {
            executor.observe(&sample(0, ts, value));
        }
        assert!(states(executor.flush()).is_empty(), "the window is open");
        // A sample of the next window closes the window ending at T; a
        // sample of it in the same batch is late, within retention.
        executor.observe(&sample(0, T + 1, 4.0));
        executor.observe(&sample(0, T - 2_000, 5.0));
        let emitted = executor.flush();
        assert!(emitted.late_states.is_empty(), "sent at the idle close");
        assert_eq!(ends(&states(emitted)), [(T, 3)]);
        // The idle close sends the late state; the window ending at T + 5 s
        // stays open until the clock is past it.
        let emitted = executor.close_idle(T + 5_000);
        assert_eq!(ends(&emitted.late_states), [(T, 1)]);
        assert!(states(emitted).is_empty());
        // The newest window now ends at T + 75 s: retention keeps windows
        // ending after T + 15 s.
        executor.observe(&sample(0, T + 70_001, 6.0));
        assert_eq!(ends(&states(executor.flush())), [(T + 5_000, 1)]);
        executor.observe(&sample(0, T - 2_000, 7.0));
        executor.observe(&sample(0, T + 12_000, 8.0));
        assert_eq!(executor.counts()[0].beyond_retention, 2);
        executor.observe(&sample(0, T + 16_000, 9.0));
        let emitted = executor.drain();
        assert_eq!(ends(&emitted.late_states), [(T + 20_000, 1)]);
        assert_eq!(ends(&states(emitted)), [(T + 75_000, 1)]);
        // Late after a drain too.
        executor.observe(&sample(0, T + 74_000, 10.0));
        let emitted = executor.drain();
        assert_eq!(ends(&emitted.late_states), [(T + 75_000, 1)]);
        assert_eq!(
            executor.counts(),
            [ViewSampleCounts {
                folded: 8,
                beyond_retention: 2,
                rejected: 0
            }]
        );
    }

    /// A value the view's DDSketch refuses (NaN, ±Inf, a nonzero magnitude
    /// below its range) is dropped and counted; the window's other samples
    /// and series build as without it.
    #[test]
    fn values_the_sketch_refuses_are_dropped_and_counted() {
        let samples = samples();
        let mut with_bad = samples.clone();
        for (i, value) in [(0, f64::NAN), (1, f64::INFINITY), (2, 5e-324)] {
            with_bad.insert(60, sample(i, T - 2_500, value));
        }
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let mut built = Vec::new();
        for obs in &with_bad {
            executor.observe(obs);
            built.extend(states(executor.flush()));
        }
        built.extend(states(executor.drain()));
        assert_eq!(
            executor.counts(),
            [ViewSampleCounts {
                folded: samples.len() as u64,
                beyond_retention: 0,
                rejected: 3
            }]
        );
        assert_eq!(bytes_of(&built, 1), executor_build(Q01, 1, &samples));
    }

    /// `Q01_LABELS` with its `region` predicate renamed to label `name`
    /// matching `value`: `data{<name>="<value>", service!="s1"}`.
    fn q01_labels_on(name: &str, value: &str) -> String {
        Q01_LABELS
            .replace("\"region\"", &format!("\"{name}\""))
            .replace("\"r0\"", &format!("\"{value}\""))
    }

    /// The `label_0` values of `states`' series.
    fn label_0s(states: &[StateEnvelope]) -> Vec<String> {
        let selected: std::collections::BTreeSet<String> = states
            .iter()
            .map(|s| {
                s.labels
                    .iter()
                    .find(|kv| kv.key == "label_0")
                    .unwrap()
                    .value
                    .clone()
            })
            .collect();
        selected.into_iter().collect()
    }

    /// `data{job="j0", service!="s1"}`: `job` is the resource's
    /// `service.name`, as the backend's raw path labels the series. Series
    /// 0, 2 and 4 have `service.name` `j0` and `service` `s0`.
    #[test]
    fn a_job_predicate_selects_by_the_resources_service_name() {
        let states = build(&q01_labels_on("job", "j0"), &samples(), 7);
        assert_eq!(label_0s(&states), ["l0", "l2", "l4"]);
    }

    /// `data{deploy_region="r0", service!="s1"}` over points whose attribute
    /// is `deploy.region`: the label is the attribute's Prometheus name.
    #[test]
    fn a_predicate_reads_the_attributes_prometheus_label_name() {
        let samples: Vec<Observation> = samples()
            .into_iter()
            .map(|mut obs| {
                for kv in &mut obs.labels {
                    if kv.key == "region" {
                        kv.key = "deploy.region".into();
                    }
                }
                obs
            })
            .collect();
        let states = build(&q01_labels_on("deploy_region", "r0"), &samples, 7);
        assert_eq!(label_0s(&states), ["l0", "l3"]);
    }

    /// Points whose attributes differ only in ways Prometheus' translation
    /// erases (`a.b` vs `a_b`, an empty attribute, a resource attribute that
    /// is no label) are one series, as the backend keys them: one state per
    /// window holding every sample, one state sequence.
    #[test]
    fn points_with_one_prometheus_label_set_are_one_series() {
        let point = |resource: Vec<KeyValue>, labels: Vec<KeyValue>, ts: u64, value: f64| {
            let mut obs = sample(0, ts, value);
            obs.resource_labels = resource;
            obs.labels = labels;
            obs
        };
        let job = || KeyValue::new("service.name", "j0");
        let samples = [
            point(vec![job()], vec![KeyValue::new("a.b", "x")], T - 3_000, 1.0),
            point(vec![job()], vec![KeyValue::new("a_b", "x")], T - 2_000, 2.0),
            point(
                vec![job(), KeyValue::new("host.name", "h1")],
                vec![KeyValue::new("a_b", "x"), KeyValue::new("empty", "")],
                T - 1_000,
                3.0,
            ),
        ];
        let states = build(Q01, &samples, 1);
        assert_eq!(states.len(), 1, "{states:#?}");
        assert_eq!(states[0].count, 3);
        assert_eq!(
            prometheus_labels(&states[0].resource_labels, &states[0].labels, &[]),
            [KeyValue::new("a_b", "x"), KeyValue::new("job", "j0")]
        );
        assert_eq!(states[0].state_sequence.unwrap().sequence, 0);
    }

    /// The exact fixture plus `Q01`'s DDSketch view (node 100) over the same
    /// `Scan`: views of one metric, width and retention whose summaries take
    /// different values.
    fn mixed_file() -> String {
        let mut file: serde_json::Value = serde_json::from_str(EXACT).unwrap();
        let q01: serde_json::Value = serde_json::from_str(Q01).unwrap();
        let mut node = q01["dag"]["nodes"][1].clone();
        node["id"] = 100.into();
        let mut edge = q01["dag"]["edges"][0].clone();
        edge["consumer"] = 100.into();
        file["dag"]["nodes"].as_array_mut().unwrap().push(node);
        file["dag"]["edges"].as_array_mut().unwrap().push(edge);
        file["dag"]["roots"]
            .as_array_mut()
            .unwrap()
            .push(100.into());
        file.to_string()
    }

    /// A value only the DDSketch refuses (NaN, +Inf, `5e-324`) is dropped
    /// for the DDSketch view only: `Sum`, `Count`, `Min` and `Max` take it,
    /// as PromQL's `*_over_time` do.
    #[test]
    fn a_value_one_sketch_refuses_is_dropped_for_that_view_only() {
        let file = mixed_file();
        let views = super::super::views_file::parse(&file).expect("loads");
        let mut executor = ViewExecutor::new(&views).unwrap();
        for (ts, value) in [
            (T - 4_000, 1.0),
            (T - 3_000, f64::INFINITY),
            (T - 2_000, 5e-324),
            (T - 1_000, 2.0),
        ] {
            executor.observe(&sample(0, ts, value));
        }
        let built = states(executor.drain());
        let count_of = |node: u64| {
            let state = built
                .iter()
                .find(|s| s.view.as_ref().unwrap().node_id == node && s.window_end_ms == T)
                .unwrap_or_else(|| panic!("no state of node {node}"));
            state.count
        };
        assert_eq!(count_of(100), 2, "DDSketch drops +Inf and 5e-324");
        for (kind, node) in exact_nodes() {
            assert_eq!(count_of(node), 4, "{kind:?} takes every value");
        }
        let index = views
            .views
            .iter()
            .position(|v| v.identity.node_id == 100)
            .unwrap();
        for (i, counts) in executor.counts().iter().enumerate() {
            let rejected = if i == index { 2 } else { 0 };
            assert_eq!(counts.rejected, rejected, "view {i}");
        }
    }

    /// A series is evicted once the window after its last one has closed,
    /// and its id reused by the next new series; a series seen again is
    /// interned anew and its states keep its own attributes.
    #[test]
    fn closed_series_are_evicted_and_ids_reused() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        executor.observe(&sample(0, T - 1_000, 1.0));
        executor.observe(&sample(1, T - 1_000, 2.0));
        states(executor.flush());
        // Series 2 only, two windows later: 0 and 1 are evicted.
        executor.observe(&sample(2, T + 6_000, 3.0));
        assert_eq!(states(executor.flush()).len(), 2);
        let metric = &executor.metrics["data"];
        assert_eq!(metric.ids.len(), 1);
        assert_eq!(metric.series.iter().flatten().count(), 1);
        assert_eq!(metric.free_ids.len(), 2);
        // Series 1 again: it takes a freed id.
        executor.observe(&sample(1, T + 7_000, 4.0));
        let drained = states(executor.drain());
        assert_eq!(executor.metrics["data"].series.len(), 3);
        let mut labels: Vec<String> = drained
            .iter()
            .map(|s| {
                s.labels
                    .iter()
                    .find(|kv| kv.key == "label_0")
                    .unwrap()
                    .value
                    .clone()
            })
            .collect();
        labels.sort();
        assert_eq!(labels, ["l1", "l2"]);
    }

    /// A series whose next sample arrives in a later request of the next
    /// window keeps its id: closing a window evicts only the series absent
    /// for a whole window after their last one, so a steady series is
    /// interned (and its labels translated) once.
    #[test]
    fn a_series_seen_every_window_keeps_its_id() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        executor.observe(&sample(0, T - 1_000, 1.0));
        executor.observe(&sample(1, T - 1_000, 2.0));
        states(executor.flush());
        // Series 0 first in the next window closes the window ending at T;
        // series 1 arrives in a later request of the same window.
        executor.observe(&sample(0, T + 1_000, 3.0));
        states(executor.flush());
        assert!(executor.metrics["data"].free_ids.is_empty(), "none evicted");
        executor.observe(&sample(1, T + 2_000, 4.0));
        assert_eq!(states(executor.drain()).len(), 2);
    }

    /// Hashes everything to 0 (see [`IdentityHasher`]).
    #[derive(Default)]
    pub(super) struct CollidingHasher;

    impl std::hash::Hasher for CollidingHasher {
        fn finish(&self) -> u64 {
            0
        }

        fn write(&mut self, _: &[u8]) {}
    }

    /// `(key, value)` string attributes, in order.
    type Attributes<'a> = &'a [(&'a str, &'a str)];

    /// One OTLP request of `data`: per point, its Resource attributes, its
    /// attributes, timestamp (ms) and value.
    fn request(points: &[(Attributes<'_>, Attributes<'_>, u64, f64)]) -> OtapPdata {
        use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{
            AnyValue, KeyValue as Attribute,
        };
        use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
            Gauge, Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics,
        };
        use otel_arrow_dfe_pdata::proto::opentelemetry::resource::v1::Resource;
        use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
        use otel_arrow_dfe_pdata::OtapPayload;
        let attributes = |pairs: &[(&str, &str)]| -> Vec<Attribute> {
            pairs
                .iter()
                .map(|(k, v)| Attribute::new(*k, AnyValue::new_string(*v)))
                .collect()
        };
        let resource_metrics: Vec<ResourceMetrics> = points
            .iter()
            .map(|(resource, point, ts, value)| {
                let point = NumberDataPoint::build()
                    .time_unix_nano(ts * 1_000_000)
                    .value_double(*value)
                    .attributes(attributes(point))
                    .finish();
                ResourceMetrics {
                    resource: Some(Resource {
                        attributes: attributes(resource),
                        ..Default::default()
                    }),
                    scope_metrics: vec![ScopeMetrics {
                        metrics: vec![Metric::build()
                            .name("data")
                            .data_gauge(Gauge::new(vec![point]))
                            .finish()],
                        ..Default::default()
                    }],
                    ..Default::default()
                }
            })
            .collect();
        OtapPdata::new_todo_context(
            OtapPayload::try_from(OtlpProtoMessage::Metrics(MetricsData::new(
                resource_metrics,
            )))
            .expect("from OTLP"),
        )
    }

    /// `pdata` through [`super::super::codec::decode_each_scalar`] and
    /// [`ViewExecutor::observe_point`].
    fn decode(executor: &mut ViewExecutor, pdata: OtapPdata) {
        super::super::codec::decode_each_scalar(pdata, |point| executor.observe_point(point))
            .expect("decodes");
    }

    /// Points of equal attributes are one series, whichever request and
    /// whichever attribute order they arrive in; an id is looked up by the
    /// point's bytes (every identity hashes alike here).
    #[test]
    fn equal_attributes_in_different_requests_are_one_series() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let resource: Attributes<'_> = &[("service.name", "j0")];
        let ab: Attributes<'_> = &[("region", "r0"), ("label_0", "l0")];
        let ba: Attributes<'_> = &[("label_0", "l0"), ("region", "r0")];
        decode(&mut executor, request(&[(resource, ab, T - 3_000, 1.0)]));
        decode(
            &mut executor,
            request(&[
                (resource, ab, T - 2_000, 2.0),
                (resource, ba, T - 1_000, 3.0),
            ]),
        );
        decode(&mut executor, request(&[(resource, ba, T - 500, 4.0)]));
        // Both orders are remembered, for the one series.
        let metric = &executor.metrics["data"];
        assert_eq!(metric.series.iter().flatten().count(), 1);
        assert_eq!(metric.by_identity.len(), 2);
        assert!(metric.by_identity.values().all(|&id| id == 0));
        let drained = states(executor.drain());
        assert_eq!(drained.len(), 1, "{drained:?}");
        assert_eq!(drained[0].count, 4);
        // The labels of the series' first point, in its order.
        assert_eq!(
            drained[0].labels,
            [
                KeyValue::new("region", "r0"),
                KeyValue::new("label_0", "l0")
            ]
        );
        assert_eq!(
            drained[0].resource_labels,
            [KeyValue::new("service.name", "j0")]
        );
    }

    /// Attribute sets that differ only in how their bytes split into keys,
    /// values and sections are distinct series, though every identity
    /// hashes alike here; values holding the key's own separators and
    /// quotes too.
    #[test]
    fn different_attributes_never_share_a_series() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let none: Attributes<'_> = &[];
        let sets: [(Attributes<'_>, Attributes<'_>); 11] = [
            (none, &[("ab", "c")]),
            (none, &[("a", "bc")]),
            (none, &[("a", "b"), ("c", "d")]),
            (&[("service.name", "b")], none),
            (&[("service.name", "b")], &[("a", "b")]),
            (none, &[("a", "b")]),
            (none, &[("a", "b;c=d")]),
            (none, &[("a", "b;c=d;")]),
            (none, &[("a", "b"), ("c", "d;")]),
            (none, &[("a", r#"b", c="d"#)]),
            (none, &[("a", "b\\"), ("c", "d")]),
        ];
        let points: Vec<_> = sets
            .iter()
            .enumerate()
            .map(|(i, (resource, point))| (*resource, *point, T - 1_000, 1.0 + i as f64))
            .collect();
        // Twice, in two requests: the second finds each by its identity.
        let mut seen = std::collections::BTreeSet::new();
        for pdata in [request(&points), request(&points)] {
            decode(&mut executor, pdata);
            let metric = &executor.metrics["data"];
            assert_eq!(metric.series.iter().flatten().count(), sets.len());
            assert_eq!(metric.by_identity.len(), sets.len());
            seen.extend(metric.by_identity.values().copied());
        }
        assert_eq!(seen.len(), sets.len());
        let drained = states(executor.drain());
        assert_eq!(drained.len(), sets.len());
        assert!(drained.iter().all(|s| s.count == 2), "{drained:?}");
    }

    /// Non-string attribute values are labels under the text the contract's
    /// rule gives them (`prometheus_labels::AttributeValue::label_text`), as
    /// on the backend's raw path: points that differ only in an int
    /// attribute are two series, and each state carries its value's text.
    #[test]
    fn non_string_attributes_are_labels_by_their_text() {
        use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{
            any_value::Value, AnyValue, KeyValue as Attribute,
        };
        use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
            Gauge, Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics,
        };
        use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
        use otel_arrow_dfe_pdata::OtapPayload;
        let typed = |key: &str, value: Value| Attribute {
            key: key.into(),
            value: Some(AnyValue { value: Some(value) }),
        };
        let point = |code: i64, ts: u64| {
            NumberDataPoint::build()
                .time_unix_nano(ts * 1_000_000)
                .value_double(1.0)
                .attributes(vec![
                    typed("label_0", Value::StringValue("l0".into())),
                    typed("code", Value::IntValue(code)),
                    typed("ok", Value::BoolValue(code < 300)),
                    typed("ratio", Value::DoubleValue(1.5)),
                    typed("raw", Value::BytesValue(vec![1, 2])),
                ])
                .finish()
        };
        let data = MetricsData::new(vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric::build()
                    .name("data")
                    .data_gauge(Gauge::new(vec![
                        point(200, T - 2_000),
                        point(500, T - 1_000),
                    ]))
                    .finish()],
                ..Default::default()
            }],
            ..Default::default()
        }]);
        let pdata = OtapPdata::new_todo_context(
            OtapPayload::try_from(OtlpProtoMessage::Metrics(data)).expect("from OTLP"),
        );
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        decode(&mut executor, pdata);
        let mut labels: Vec<Vec<KeyValue>> = states(executor.drain())
            .into_iter()
            .map(|state| {
                assert_eq!(state.count, 1);
                state.labels
            })
            .collect();
        labels.sort_by(|a, b| a[1].value.cmp(&b[1].value));
        let expected = |code: &str, ok: &str| {
            vec![
                KeyValue::new("label_0", "l0"),
                KeyValue::new("code", code),
                KeyValue::new("ok", ok),
                KeyValue::new("ratio", "1.5"),
                KeyValue::new("raw", "[1, 2]"),
            ]
        };
        assert_eq!(labels, [expected("200", "true"), expected("500", "false")]);
    }

    /// An evicted series' identity is forgotten with it, so a freed id taken
    /// by another series is not found under the old identity.
    #[test]
    fn evicted_identities_are_forgotten() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let none: Attributes<'_> = &[];
        let l0: Attributes<'_> = &[("label_0", "l0")];
        let l1: Attributes<'_> = &[("label_0", "l1")];
        decode(&mut executor, request(&[(none, l0, T - 1_000, 1.0)]));
        states(executor.flush());
        // Series l1 two windows later takes l0's id once l0 is evicted.
        decode(&mut executor, request(&[(none, l1, T + 6_000, 2.0)]));
        states(executor.flush());
        decode(&mut executor, request(&[(none, l0, T + 7_000, 3.0)]));
        let metric = &executor.metrics["data"];
        assert_eq!(metric.series.iter().flatten().count(), 2);
        assert_eq!(metric.by_identity.len(), 2);
        let mut drained: Vec<(String, u64)> = states(executor.drain())
            .into_iter()
            .map(|s| (s.labels[0].value.clone(), s.count))
            .collect();
        drained.sort();
        assert_eq!(drained, [("l0".to_string(), 1), ("l1".to_string(), 1)]);
    }

    /// Other metrics, and points that are not float samples, are ignored.
    #[test]
    fn points_no_view_reads_are_ignored() {
        let views = super::super::views_file::parse(Q01).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let mut other = sample(0, T, 1.0);
        other.metric = "other".into();
        executor.observe(&other);
        let mut hash = sample(0, T, 1.0);
        hash.value = ObservationValue::hash(7);
        executor.observe(&hash);
        assert!(states(executor.flush()).is_empty());
        assert!(states(executor.drain()).is_empty());
        assert_eq!(executor.counts(), [ViewSampleCounts::default()]);
    }

    /// q01 with label matchers (`data{region="r0", service!="s1"}`) and
    /// three more views of `data`: node 2, KLL k = 200 in 5 s windows (its
    /// own refresh group: a KLL takes values q01's DDSketch refuses), node 3,
    /// DDSketch α 0.01 in 10 s windows (its own runs), and node 5, q01's
    /// DDSketch over a second `Scan` of the same schema that matches
    /// `service!="s1"` only (q01's group, reading the shared `Scan` once; its
    /// other selection gives it its own match key, as two views of one match
    /// key are refused). Each view's states are the executor's own build of
    /// that view alone.
    #[test]
    fn several_views_of_one_metric_share_its_batches() {
        let mut file: serde_json::Value = serde_json::from_str(Q01_LABELS).unwrap();
        let chain = file["dag"]["nodes"][1].clone();
        let edge = file["dag"]["edges"][0].clone();
        let mut kll = chain.clone();
        kll["id"] = 2.into();
        kll["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
            serde_json::json!({"Sketch": "KLL"});
        kll["parameters"] = serde_json::json!({"Kll": {"k": 200}});
        kll["output_schema"]["fields"][1]["dtype"] = serde_json::json!({"Sketch": "KLL"});
        let mut wide = chain;
        wide["id"] = 3.into();
        wide["payload"]["ASAP"]["SummaryTumblingWindowChain"]["tumbling_window_width_ms"] =
            10_000.into();
        wide["parameters"] = serde_json::json!({"DDSketch": {"alpha": 0.01}});
        for (node, id) in [(kll, 2), (wide, 3)] {
            file["dag"]["nodes"].as_array_mut().unwrap().push(node);
            let mut edge = edge.clone();
            edge["consumer"] = id.into();
            file["dag"]["edges"].as_array_mut().unwrap().push(edge);
        }
        // Node 4: a second Scan of `data`, of the same schema as node 0,
        // matching `service!="s1"` only; node 5: DDSketch α 0.05 in 5 s
        // windows over it.
        let mut scan = file["dag"]["nodes"][0].clone();
        scan["id"] = 4.into();
        scan["payload"]["NonASAP"]["Scan"]["predicates"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        let mut over_scan = file["dag"]["nodes"][1].clone();
        over_scan["id"] = 5.into();
        over_scan["payload"]["ASAP"]["SummaryTumblingWindowChain"]["child"] = 4.into();
        over_scan["parameters"] = serde_json::json!({"DDSketch": {"alpha": 0.05}});
        // Its selection, as the planner derives it from its `Scan`: the
        // `service` constraint alone.
        over_scan["view_coverage"]["selection"][0]["columns"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        file["dag"]["nodes"]
            .as_array_mut()
            .unwrap()
            .extend([scan, over_scan]);
        let mut edge = edge.clone();
        edge["producer"] = 4.into();
        edge["consumer"] = 5.into();
        file["dag"]["edges"].as_array_mut().unwrap().push(edge);
        file["dag"]["roots"] = serde_json::json!([1, 2, 3, 5]);
        let file = file.to_string();

        let views = super::super::views_file::parse(&file).expect("four views load");
        let executor = ViewExecutor::new(&views).unwrap();
        let groups = &executor.metrics["data"].groups;
        assert_eq!(groups.len(), 3, "5 s DDSketch, 5 s KLL, 10 s");
        assert_eq!(groups[0].roots, [1, 5]);
        assert_eq!(groups[1].roots, [2]);
        assert_eq!(groups[0].scans.len(), 1, "nodes 0 and 4 have one schema");
        assert_eq!(groups[0].scans[0].readers, 2, "node 0 once, node 4 once");

        let samples = samples();
        let states = build(&file, &samples, 7);
        for (node, sketch_type) in [
            (1, SketchType::DDSketch),
            (2, SketchType::KLLSketch),
            (3, SketchType::DDSketch),
            (5, SketchType::DDSketch),
        ] {
            let reference = executor_build(&file, node, &samples);
            assert!(!reference.is_empty());
            assert_eq!(bytes_of(&states, node), reference, "node {node}");
            assert!(states
                .iter()
                .filter(|s| s.view.as_ref().unwrap().node_id == node)
                .all(|s| s.sketch_type == sketch_type
                    && s.metric_name == format!("data.asap_view.{node}")));
        }
    }

    /// `data{region="r0", service!="s1"}`: the executor applies the `Scan`'s
    /// matchers. Series 0 and 3 are in `r0`; series 0 is `s0`, and series 3
    /// has no `service`, which PromQL's `!=` keeps.
    #[test]
    fn label_matchers_select_series() {
        let samples = samples();
        let states = build(Q01_LABELS, &samples, 7);
        let selected: std::collections::BTreeSet<String> = states
            .iter()
            .map(|s| {
                s.labels
                    .iter()
                    .find(|kv| kv.key == "label_0")
                    .unwrap()
                    .value
                    .clone()
            })
            .collect();
        assert_eq!(selected.into_iter().collect::<Vec<_>>(), ["l0", "l3"]);
        assert_eq!(
            bytes_of(&states, 1),
            executor_build(Q01_LABELS, 1, &samples)
        );
    }

    const EXACT: &str =
        include_str!("../../tests/fixtures/collector-views/exact/collector-views.json");

    /// The exact fixture's view nodes, by family: `Sum`, `Count`, `Min`,
    /// `Max` per series in 5 s windows over `data`.
    fn exact_nodes() -> [(ExactKind, u64); 4] {
        let views = super::super::views_file::parse(EXACT).expect("loads");
        [
            ExactKind::Sum,
            ExactKind::Count,
            ExactKind::Min,
            ExactKind::Max,
        ]
        .map(|kind| {
            let view = views
                .views
                .iter()
                .find(|v| v.summary == SummaryFamily::Exact(kind))
                .unwrap_or_else(|| panic!("no {kind:?} view"));
            assert_eq!(view.tumbling_window_width_ms, 5_000);
            (kind, view.identity.node_id)
        })
    }

    /// An exact state's value from its view-layout record: a `Sum`'s sum
    /// plus its compensation, a `Count`, or a `Min`'s or `Max`'s value
    /// (`None`: no sample).
    fn exact_value(kind: ExactKind, record: &[u8]) -> Option<f64> {
        let word = |i: usize| u64::from_le_bytes(record[8 * i..8 * i + 8].try_into().unwrap());
        match kind {
            ExactKind::Sum => {
                assert_eq!(record.len(), 24);
                (word(2) == 1).then(|| f64::from_bits(word(0)) + f64::from_bits(word(1)))
            }
            ExactKind::Count => {
                assert_eq!(record.len(), 8);
                Some(word(0) as f64)
            }
            ExactKind::Min | ExactKind::Max => {
                assert_eq!(record.len(), 16);
                (word(0) == 1).then(|| f64::from_bits(word(1)))
            }
            other => panic!("{other:?}"),
        }
    }

    /// Every exact state's payload is `[format version 1][kind]` then the
    /// view-layout record, kind 0 `Sum`, 1 `Count`, 2 `Min`, 3 `Max`.
    #[test]
    fn exact_states_carry_the_format_version_and_kind() {
        let samples: Vec<Observation> = (0..4).map(|i| sample(0, T - 1_000 * i, 1.0)).collect();
        let states = build(EXACT, &samples, 1);
        for (kind, node) in exact_nodes() {
            let state = states
                .iter()
                .find(|s| s.view.as_ref().unwrap().node_id == node)
                .unwrap();
            let code = match kind {
                ExactKind::Sum => 0,
                ExactKind::Count => 1,
                ExactKind::Min => 2,
                ExactKind::Max => 3,
                other => panic!("{other:?}"),
            };
            assert_eq!(state.payload[..2], [1, code], "{kind:?}");
            // Four samples of 1.0: sum and count 4, min and max 1.
            let expected = match kind {
                ExactKind::Sum | ExactKind::Count => 4.0,
                _ => 1.0,
            };
            assert_eq!(
                exact_value(kind, &state.payload[2..]),
                Some(expected),
                "{kind:?}"
            );
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Series 0's samples on both sides of the window end T (Prometheus
    /// windows `(end - 5 s, end]`): T - 5 s itself is in the window before;
    /// T - 4999 ms, T - 2500 ms and T are in the window ending at T; T + 1 ms
    /// and T + 5 s in the window ending at T + 5 s. Each view's state of
    /// each window holds exactly its window's samples, its envelope counts
    /// them, and the states are the golden vectors: the executor's
    /// fixed-width little-endian view layout, which ASAPQuery-backend
    /// stores for the state it builds of the same view.
    #[test]
    fn exact_views_build_per_window_states_on_prometheus_boundaries() {
        let samples: Vec<Observation> = [
            (T - 5_000, 100.0),
            (T - 4_999, 1.0),
            (T - 2_500, 4.0),
            (T, 2.5),
            (T + 1, 10.0),
            (T + 5_000, -3.0),
        ]
        .into_iter()
        .map(|(ts, value)| sample(0, ts, value))
        .collect();
        let states = build(EXACT, &samples, 2);
        let states = by_key(&states);
        let series = series_key(&samples[0].resource_labels, &samples[0].labels);
        // (window end, samples, golden record per view: little-endian
        // 8-byte words).
        const SEEN: &str = "0100000000000000";
        const NO_COMPENSATION: &str = "0000000000000000";
        let golden = [
            (
                T - 5_000,
                1,
                [
                    // Sum 100.0.
                    format!("0000000000005940{NO_COMPENSATION}{SEEN}"),
                    // Count 1.
                    "0100000000000000".to_string(),
                    // Min, Max 100.0.
                    format!("{SEEN}0000000000005940"),
                    format!("{SEEN}0000000000005940"),
                ],
            ),
            (
                T,
                3,
                [
                    // Sum 7.5, count 3, min 1.0, max 4.0.
                    format!("0000000000001e40{NO_COMPENSATION}{SEEN}"),
                    "0300000000000000".to_string(),
                    format!("{SEEN}000000000000f03f"),
                    format!("{SEEN}0000000000001040"),
                ],
            ),
            (
                T + 5_000,
                2,
                [
                    // Sum 7.0, count 2, min -3.0, max 10.0.
                    format!("0000000000001c40{NO_COMPENSATION}{SEEN}"),
                    "0200000000000000".to_string(),
                    format!("{SEEN}00000000000008c0"),
                    format!("{SEEN}0000000000002440"),
                ],
            ),
        ];
        assert_eq!(states.len(), 4 * golden.len());
        for (end, count, records) in golden {
            for ((kind, node), record) in exact_nodes().into_iter().zip(records) {
                let state = states[&(node, series.clone(), end)];
                assert_eq!(state.sketch_type, SketchType::Exact, "{kind:?}");
                assert_eq!(state.metric_name, format!("data.asap_view.{node}"));
                assert_eq!(
                    (state.window_start_ms, state.window_end_ms),
                    (end - 5_000, end)
                );
                assert_eq!(state.count, count, "{kind:?} {end}");
                let header = hex(&frame_exact_state(kind, &[]).unwrap());
                assert_eq!(hex(&state.payload), header + &record, "{kind:?} {end}");
            }
        }
    }

    /// The exact views' states are byte-for-byte the executor's own build
    /// of the same samples (as ASAPQuery-backend builds the view: one batch
    /// per window), whatever the batching here, and hold the window's sum,
    /// count, minimum and maximum.
    #[test]
    fn exact_states_are_the_executors_own_build() {
        let samples = samples();
        let states = build(EXACT, &samples, 7);
        for (kind, node) in exact_nodes() {
            let reference = executor_build(EXACT, node, &samples);
            assert_eq!(reference.len(), 18, "{kind:?}");
            for batch in [1, 7, 100] {
                assert_eq!(
                    bytes_of(&build(EXACT, &samples, batch), node),
                    reference,
                    "{kind:?}, {batch} per flush"
                );
            }
            for ((_, series, end), state) in
                by_key(&states).into_iter().filter(|(k, _)| k.0 == node)
            {
                let values: Vec<f64> = samples
                    .iter()
                    .filter(|obs| {
                        series_key(&obs.resource_labels, &obs.labels) == series
                            && window_end_ms(obs.timestamp_ms, 5_000) == end
                    })
                    .map(|obs| obs.value.float)
                    .collect();
                let expected = match kind {
                    ExactKind::Sum => values.iter().sum(),
                    ExactKind::Count => values.len() as f64,
                    ExactKind::Min => values.iter().copied().fold(f64::INFINITY, f64::min),
                    _ => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                };
                let value = exact_value(kind, &state.payload[2..]).unwrap();
                assert!(
                    (value - expected).abs() <= 1e-9 * expected.abs(),
                    "{kind:?} {end}: {value} vs {expected}"
                );
                assert_eq!(state.count, values.len() as u64);
            }
        }
    }

    /// A late sample of a closed window within retention goes to a
    /// late state of that window, as for a sketch: per view, the
    /// window's state merged with its late state (sums and counts added,
    /// the smaller minimum, the larger maximum) is the state of all the
    /// window's samples on time, and the late state counts the late samples.
    #[test]
    fn exact_late_states_merge_into_the_on_time_state() {
        // Integral values, so a sum is exact in any order.
        let samples: Vec<Observation> = samples()
            .into_iter()
            .map(|mut obs| {
                obs.value = ObservationValue::float((obs.value.float * 8.0).round());
                obs
            })
            .collect();
        let on_time = build(EXACT, &samples, 7);
        let on_time = by_key(&on_time);
        let (late, early): (Vec<Observation>, Vec<Observation>) = samples
            .iter()
            .cloned()
            .partition(|obs| obs.timestamp_ms == T - 5_000 + 10);
        let views = super::super::views_file::parse(EXACT).unwrap();
        let mut executor = ViewExecutor::new(&views).unwrap();
        let mut windows = Vec::new();
        for obs in &early {
            executor.observe(obs);
        }
        windows.extend(states(executor.flush()));
        for obs in &late {
            executor.observe(obs);
        }
        let emitted = executor.flush();
        assert!(
            emitted.late_states.is_empty(),
            "a flush keeps late runs open"
        );
        windows.extend(states(emitted));
        let emitted = executor.drain();
        let late_states = emitted.late_states.clone();
        windows.extend(states(emitted));
        assert_eq!(late_states.len(), 4 * 6, "one per view and series");
        assert!(executor
            .counts()
            .iter()
            .all(|c| c.folded == 6 * 8 * 3 && c.beyond_retention == 0 && c.rejected == 0));
        let windows = by_key(&windows);
        assert_eq!(windows.len(), on_time.len());
        let nodes: Map<u64, ExactKind> = exact_nodes().into_iter().map(|(k, n)| (n, k)).collect();
        for (key, late_state) in by_key(&late_states) {
            let kind = nodes[&key.0];
            assert_eq!(key.2, T);
            assert_eq!(late_state.count, 1);
            assert_eq!(late_state.sketch_type, SketchType::Exact);
            let window = windows[&key];
            assert_eq!(window.count, 7);
            let (a, b) = (
                exact_value(kind, &window.payload[2..]).unwrap(),
                exact_value(kind, &late_state.payload[2..]).unwrap(),
            );
            let merged = match kind {
                ExactKind::Sum | ExactKind::Count => a + b,
                ExactKind::Min => a.min(b),
                _ => a.max(b),
            };
            assert_eq!(
                merged,
                exact_value(kind, &on_time[&key].payload[2..]).unwrap(),
                "{kind:?}"
            );
        }
    }

    /// Exact states carry the sequence frame as sketches do: per view,
    /// series and window a full (0), then a delta per emission of the open
    /// window and per late state. Two late states of one late sample of the
    /// same value each are equal records (`Count` 1, `Sum` 5.0) but
    /// numbers 1 and 2 in their state sequence, so the backend merges both, and
    /// the increments add up to the window's state.
    #[test]
    fn exact_deltas_and_equal_late_states_carry_distinct_sequences() {
        let views = super::super::views_file::parse(EXACT).unwrap();
        let mut executor = ViewExecutor::with_instance_id(&views, 9).unwrap();
        executor.observe(&sample(0, T - 4_000, 1.0));
        let full = states(executor.emit_open());
        executor.observe(&sample(0, T - 3_000, 2.0));
        let delta = states(executor.emit_open());
        // The next window's sample closes the window ending at T.
        executor.observe(&sample(0, T + 1, 3.0));
        let emitted = states(executor.flush());
        let mut late_states = Vec::new();
        for _ in 0..2 {
            executor.observe(&sample(0, T - 1_000, 5.0));
            late_states.push(executor.close_idle(T + 1));
        }
        let late_states: Vec<Vec<StateEnvelope>> =
            late_states.into_iter().map(|c| c.late_states).collect();
        for (kind, node) in exact_nodes() {
            let of_view = |states: &[StateEnvelope]| -> Vec<(u64, u64, Vec<u8>)> {
                states
                    .iter()
                    .filter(|s| s.view.as_ref().unwrap().node_id == node && s.window_end_ms == T)
                    .map(|s| {
                        let state_sequence = s
                            .state_sequence
                            .expect("an exact state has a state sequence");
                        assert_eq!(state_sequence.collector_instance_id, 9);
                        (state_sequence.sequence, s.count, s.payload.clone())
                    })
                    .collect()
            };
            let [(s0, c0, _)] = of_view(&full)[..] else {
                panic!("{kind:?} full")
            };
            let [(s1, c1, _)] = of_view(&delta)[..] else {
                panic!("{kind:?} delta")
            };
            assert!(of_view(&emitted).is_empty(), "nothing new at the close");
            let [(s2, c2, ref first)] = of_view(&late_states[0])[..] else {
                panic!("{kind:?} first late state")
            };
            let [(s3, c3, ref second)] = of_view(&late_states[1])[..] else {
                panic!("{kind:?} second late state")
            };
            assert_eq!((s0, s1, s2, s3), (0, 1, 2, 3), "{kind:?}");
            assert_eq!((c0, c1, c2, c3), (1, 1, 1, 1), "{kind:?}");
            assert_eq!(first, second, "{kind:?}: equal records, distinct sequences");
        }
    }
}
