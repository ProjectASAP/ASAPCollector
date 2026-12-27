//! `urn:asap:processor:collector_views`: builds the states of an installed
//! plan's collector views on ASAPQuery's executor (`asap-executor`)
//! ([`super::view_executor`]) and sends them as OTLP metrics, each a Summary
//! point with the framed state in `asap.state`, the series' Resource,
//! Scope and attributes, and the view identity as metric metadata
//! ([`super::codec`]).
//!
//! It loads the control plane's `collector-views.json`
//! ([`super::views_file::load`]); a file the collector cannot execute
//! fails start-up. Each received message is acknowledged and its points of
//! the views' metrics are built; other points are ignored. A window closes
//! when a later sample of its metric passes it, or on the idle timer once the
//! wall clock is the processor's queued-points wait past its end, as
//! `asap_sketches` closes its tumbling windows; shutdown closes every open
//! window. A late sample of a window still within the view's retention goes
//! into a late state of that window, sent at the next timer tick (or
//! shutdown) as the window's own state is; ASAPQuery-backend merges it into
//! the committed window.
//!
//! Every state carries its place in its state sequence ([`crate::envelope::StateSequence`]):
//! the processor's collector instance id, drawn at start, as the metric's
//! `asap.collector_instance_id` metadata, and the record's sequence number in the
//! sequence frame in front of its `asap.state` bytes. A restarted collector has
//! a new instance id, so its state sequences start again with a full.
//!
//! Per-view counters: [`ViewMetrics`].
//!
//! ```yaml
//! collector_views:
//!   type: urn:asap:processor:collector_views
//!   config:
//!     collector_views: /etc/asap/collector-views.json
//!     # optional; absent: windows are emitted at their close only
//!     open_window_emit_interval_ms: 1000
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_engine::config::ProcessorConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::{AckMsg, NodeControlMsg};
use otel_arrow_dfe_engine::error::Error;
use otel_arrow_dfe_engine::local::processor as local;
use otel_arrow_dfe_engine::message::Message;
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::processor::ProcessorWrapper;
use otel_arrow_dfe_engine::MessageSourceLocalEffectHandlerExtension as _;
use otel_arrow_dfe_engine::{ConsumerEffectHandlerExtension, ProcessorFactory};
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_otap::OTAP_PROCESSOR_FACTORIES;
use otel_arrow_dfe_telemetry::instrument::Counter;
use otel_arrow_dfe_telemetry::metrics::MetricSet;
use otel_arrow_dfe_telemetry_macros::{attribute_set, metric_set};
use serde::Deserialize;

use super::codec::{decode_each_scalar, encode_envelopes_to_pdata};
use super::processor::{tumbling_idle_close_now_ms, MAX_TUMBLING_TIMER_PERIOD};
use super::view_executor::{Emitted, ViewExecutor, ViewSampleCounts};
use super::views_file::load;

/// Registered URN.
pub const COLLECTOR_VIEWS_URN: &str = "urn:asap:processor:collector_views";

/// Processor configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorViewsConfig {
    /// The control plane's `collector-views.json`.
    pub collector_views: PathBuf,
    /// Also emit every open window's new samples this often (ms), as deltas
    /// after its first emission, so ASAPQuery-backend answers open windows
    /// with fresh partial states. Absent: a window is emitted at its close.
    #[serde(default)]
    pub open_window_emit_interval_ms: Option<u64>,
}

/// The view a metric set counts for: its node id in the installed plan
/// (`asap.node_id`), as decimal text, e.g. `1`.
#[attribute_set(item, registration)]
#[derive(Debug, Clone)]
struct ViewAttributes {
    #[attribute_key = "node_id"]
    node_id: String,
}

/// What the processor did with one view's samples and states.
#[metric_set(
    name = "processor.collector_views",
    registration_attributes = ViewAttributes
)]
#[derive(Debug, Default, Clone)]
struct ViewMetrics {
    /// Samples taken into the view's open windows, or, late, into a
    /// late state of their window.
    #[metric(name = "samples.folded", unit = "{sample}")]
    samples_folded: Counter<u64>,
    /// Late samples dropped because their window is beyond the view's
    /// retention.
    #[metric(name = "samples.beyond_retention", unit = "{sample}")]
    samples_beyond_retention: Counter<u64>,
    /// Samples dropped because a sketch of the view's refresh group refuses the
    /// value (NaN, ±Inf, a DDSketch magnitude outside its range).
    #[metric(name = "samples.rejected", unit = "{sample}")]
    samples_rejected: Counter<u64>,
    /// Window states sent downstream at their window's close.
    #[metric(name = "states.emitted", unit = "{state}")]
    states_emitted: Counter<u64>,
    /// Late states (a closed window's late samples) sent downstream.
    #[metric(name = "states.late", unit = "{state}")]
    states_late: Counter<u64>,
    /// States sent as deltas (number ≥ 1 in their state sequence): open-window
    /// emissions after the first, closes after one, and late states.
    #[metric(name = "states.delta", unit = "{state}")]
    states_delta: Counter<u64>,
}

struct CollectorViewsProcessor {
    executor: ViewExecutor,
    timer_period: Duration,
    timer_started: bool,
    /// `open_window_emit_interval_ms`, and when open windows were last
    /// emitted.
    open_window_emit_interval: Option<Duration>,
    open_windows_emitted_at: std::time::Instant,
    /// Per view, in `collector-views.json` order: its node id, its metrics,
    /// and the executor's counts as last reported.
    node_ids: Vec<u64>,
    metrics: Vec<MetricSet<ViewMetrics>>,
    reported: Vec<ViewSampleCounts>,
}

impl CollectorViewsProcessor {
    /// Sends the closed windows' states and the late states downstream as one
    /// message. A lost window, or states that do not encode, are logged and
    /// dropped, as `asap_sketches` drops a window it cannot encode.
    async fn emit(
        &mut self,
        emitted: Emitted,
        effects: &mut local::EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        for failure in &emitted.failures {
            effects
                .info(&format!("collector_views: dropping window: {failure}"))
                .await;
        }
        let windows = emitted.states.len();
        let mut states = emitted.states;
        states.extend(emitted.late_states);
        if states.is_empty() {
            return Ok(());
        }
        match encode_envelopes_to_pdata(&states) {
            Ok(pdata) => {
                effects.send_message_with_source_node(pdata).await?;
                for (n, state) in states.iter().enumerate() {
                    let view = state.view.as_ref().map(|v| v.node_id);
                    if let Some(i) = self.node_ids.iter().position(|&id| Some(id) == view) {
                        if n < windows {
                            self.metrics[i].states_emitted.inc();
                        } else {
                            self.metrics[i].states_late.inc();
                        }
                        if state.state_sequence.is_some_and(|l| l.sequence > 0) {
                            self.metrics[i].states_delta.inc();
                        }
                    }
                }
            }
            Err(error) => {
                effects
                    .info(&format!("collector_views: dropping windows: {error}"))
                    .await
            }
        }
        Ok(())
    }
}

#[async_trait(?Send)]
impl local::Processor<OtapPdata> for CollectorViewsProcessor {
    async fn process(
        &mut self,
        msg: Message<OtapPdata>,
        effects: &mut local::EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        if !self.timer_started {
            // Without the timer, idle windows close only at shutdown.
            self.timer_started = effects
                .start_periodic_timer(self.timer_period)
                .await
                .is_ok();
        }
        match msg {
            Message::PData(pdata) => {
                effects.notify_ack(AckMsg::new(pdata.clone())).await?;
                let executor = &mut self.executor;
                if let Err(error) = decode_each_scalar(pdata, |point| executor.observe_point(point))
                {
                    effects
                        .info(&format!("collector_views: dropping input: {error}"))
                        .await;
                }
                let emitted = self.executor.flush();
                self.emit(emitted, effects).await
            }
            Message::Control(NodeControlMsg::TimerTick { .. }) => {
                let emitted = self.executor.close_idle(tumbling_idle_close_now_ms());
                self.emit(emitted, effects).await?;
                match self.open_window_emit_interval {
                    Some(interval) if self.open_windows_emitted_at.elapsed() >= interval => {
                        self.open_windows_emitted_at = std::time::Instant::now();
                        let open = self.executor.emit_open();
                        self.emit(open, effects).await
                    }
                    _ => Ok(()),
                }
            }
            Message::Control(NodeControlMsg::Shutdown { .. }) => {
                let emitted = self.executor.drain();
                self.emit(emitted, effects).await
            }
            Message::Control(NodeControlMsg::CollectTelemetry {
                mut metrics_reporter,
            }) => {
                let counts = self.executor.counts();
                for ((metrics, now), last) in
                    self.metrics.iter_mut().zip(counts).zip(&mut self.reported)
                {
                    metrics.samples_folded.add(now.folded - last.folded);
                    metrics
                        .samples_beyond_retention
                        .add(now.beyond_retention - last.beyond_retention);
                    metrics.samples_rejected.add(now.rejected - last.rejected);
                    *last = *now;
                    _ = metrics_reporter.report(metrics);
                }
                Ok(())
            }
            Message::Control(_) => Ok(()),
        }
    }
}

/// Loads and compiles the configured file, refusing one the collector
/// cannot execute, and registers each view's metrics.
fn create(
    pipeline_ctx: &PipelineContext,
    node_config: &NodeUserConfig,
) -> Result<CollectorViewsProcessor, String> {
    let config: CollectorViewsConfig =
        serde_json::from_value(node_config.config.clone()).map_err(|e| e.to_string())?;
    let views = load(&config.collector_views).map_err(|e| e.to_string())?;
    let narrowest = views
        .views
        .iter()
        .map(|v| Duration::from_millis(v.tumbling_window_width_ms))
        .min()
        .unwrap_or(MAX_TUMBLING_TIMER_PERIOD);
    let executor = ViewExecutor::new(&views).map_err(|e| format!("collector_views: {e}"))?;
    let metrics = views
        .views
        .iter()
        .map(|view| {
            ViewMetrics::register(
                pipeline_ctx,
                &ViewAttributes {
                    node_id: view.identity.node_id.to_string(),
                },
            )
        })
        .collect();
    if config.open_window_emit_interval_ms == Some(0) {
        return Err("open_window_emit_interval_ms must be positive".into());
    }
    let open_window_emit_interval = config
        .open_window_emit_interval_ms
        .map(Duration::from_millis);
    Ok(CollectorViewsProcessor {
        executor,
        timer_period: open_window_emit_interval
            .map_or(narrowest, |interval| narrowest.min(interval))
            .min(MAX_TUMBLING_TIMER_PERIOD),
        timer_started: false,
        open_window_emit_interval,
        open_windows_emitted_at: std::time::Instant::now(),
        node_ids: views.views.iter().map(|v| v.identity.node_id).collect(),
        metrics,
        reported: vec![ViewSampleCounts::default(); views.views.len()],
    })
}

#[allow(unsafe_code)]
#[distributed_slice(OTAP_PROCESSOR_FACTORIES)]
static COLLECTOR_VIEWS: ProcessorFactory<OtapPdata> = ProcessorFactory {
    name: COLLECTOR_VIEWS_URN,
    create: |pipeline_ctx: PipelineContext,
             node: NodeId,
             node_config: Arc<NodeUserConfig>,
             processor_config: &ProcessorConfig,
             _: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
        let processor = create(&pipeline_ctx, &node_config).map_err(|error| {
            otel_arrow_dfe_config::error::Error::InvalidUserConfig {
                error: format!("collector_views: {error}"),
            }
        })?;
        Ok(ProcessorWrapper::local(
            processor,
            node,
            node_config,
            processor_config,
        ))
    },
    wiring_contract: otel_arrow_dfe_engine::wiring_contract::WiringContract::UNRESTRICTED,
    validate_config: otel_arrow_dfe_config::validation::validate_typed_config::<CollectorViewsConfig>,
};

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use otel_arrow_dfe_engine::context::ControllerContext;
    use otel_arrow_dfe_engine::testing::processor::TestRuntime;
    use otel_arrow_dfe_engine::testing::test_node;
    use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{AnyValue, KeyValue};
    use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
        Gauge, Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };
    use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
    use otel_arrow_dfe_pdata::OtapPayload;
    use otel_arrow_dfe_telemetry::metrics::MetricValue;
    use otel_arrow_dfe_telemetry::registry::TelemetryRegistryHandle;

    const FIXTURE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/collector-views/q01/collector-views.json"
    );
    /// 2026-01-01T00:00:00Z, a window end.
    const T_MS: u64 = 1_767_225_600_000;

    /// One message of `data`: a sample per `(series, timestamp ms, value)`.
    pub(crate) fn message(samples: &[(u64, u64, f64)]) -> OtapPdata {
        let points = samples
            .iter()
            .map(|&(series, ts, value)| {
                NumberDataPoint::build()
                    .time_unix_nano(ts * 1_000_000)
                    .value_double(value)
                    .attributes(vec![KeyValue::new(
                        "label_0",
                        AnyValue::new_string(format!("l{series}")),
                    )])
                    .finish()
            })
            .collect::<Vec<_>>();
        let metric = Metric::build()
            .name("data")
            .data_gauge(Gauge::new(points))
            .finish();
        let data = MetricsData::new(vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..Default::default()
            }],
            ..Default::default()
        }]);
        OtapPdata::new_todo_context(
            OtapPayload::try_from(OtlpProtoMessage::Metrics(data)).expect("from OTLP"),
        )
    }

    /// The counters of metric set `set` in `registry`, by the set's `node_id`
    /// attribute (empty without one) and counter name.
    pub(crate) fn counters(
        registry: &TelemetryRegistryHandle,
        set: &str,
    ) -> BTreeMap<(String, String), u64> {
        let mut out = BTreeMap::new();
        registry.visit_current_metrics_with_item_attrs(
            |desc, _, attributes, values| {
                if desc.name != set {
                    return;
                }
                let node_id = attributes
                    .iter()
                    .find(|(key, _)| *key == "node_id")
                    .map_or("", |(_, value)| value);
                for (field, value) in values {
                    if let MetricValue::U64(value) = value {
                        *out.entry((node_id.to_string(), field.name.to_string()))
                            .or_default() += value;
                    }
                }
            },
            false,
        );
        out
    }

    /// The collector-views file ASAPQuery's `asapdb-cli plan` writes for
    /// `planner-layering-example1` with raw data kept: the planner pushes
    /// none of its nodes to the collector, so `dag` is empty and every metric
    /// is read raw (a copy of ASAPQuery's corpus golden file).
    pub(crate) const NOTHING_PUSHED_FIXTURE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/collector-views/nothing-pushed/collector-views.json"
    );

    /// The processor starts with [`NOTHING_PUSHED_FIXTURE`]: it acknowledges
    /// samples and sends no state.
    #[test]
    fn starts_with_an_empty_dag_and_sends_nothing() {
        let runtime = TestRuntime::new();
        let pipeline_ctx = ControllerContext::new(runtime.metrics_registry())
            .pipeline_context_with("grp".into(), "pipeline".into(), 0, 1, 0);
        let mut node_config = NodeUserConfig::new_processor_config(COLLECTOR_VIEWS_URN);
        node_config.config = serde_json::json!({ "collector_views": NOTHING_PUSHED_FIXTURE });
        let processor = create(&pipeline_ctx, &node_config).expect("an empty sub-DAG loads");
        assert!(processor.node_ids.is_empty());
        let processor = ProcessorWrapper::local(
            processor,
            test_node(runtime.config().name.clone()),
            Arc::new(node_config),
            runtime.config(),
        );
        runtime
            .set_processor(processor)
            .run_test(move |mut ctx| async move {
                let samples = [(0, T_MS - 1_000, 1.0), (0, T_MS + 1_000, 2.0)];
                ctx.process(Message::PData(message(&samples)))
                    .await
                    .unwrap();
                ctx.process(Message::Control(NodeControlMsg::TimerTick {}))
                    .await
                    .unwrap();
                assert!(ctx.drain_pdata().await.is_empty());
            })
            .validate(|_| async {});
    }

    /// [`NOTHING_PUSHED_FIXTURE`] edited to mark its metric dropped: no view
    /// would build `http_requests_total`, so its samples would be lost. The
    /// processor refuses to start.
    #[test]
    fn refuses_an_empty_dag_that_drops_a_metric() {
        let mut file: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(NOTHING_PUSHED_FIXTURE).unwrap())
                .unwrap();
        file["backend_reads_raw"]["http_requests_total"] = false.into();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("collector-views.json");
        std::fs::write(&path, file.to_string()).unwrap();
        let runtime = TestRuntime::<OtapPdata>::new();
        let pipeline_ctx = ControllerContext::new(runtime.metrics_registry())
            .pipeline_context_with("grp".into(), "pipeline".into(), 0, 1, 0);
        let mut node_config = NodeUserConfig::new_processor_config(COLLECTOR_VIEWS_URN);
        node_config.config = serde_json::json!({ "collector_views": path });
        let Err(error) = create(&pipeline_ctx, &node_config) else {
            panic!("a file dropping a metric no view reads starts");
        };
        assert!(
            error.contains("http_requests_total") && error.contains("no collector view reads it"),
            "{error}"
        );
    }

    /// Three series in the window ending at T, and a NaN; then a sample of
    /// the next window, which closes it (three states), a late sample of it
    /// (within q01's 60 s retention) and one of the window ending 70 s
    /// before T (beyond it). The timer tick closes the next window and the
    /// late sample's late state (one message, two states). The counters
    /// report 8 folded, 1 beyond retention, 1 rejected, 4 window states and
    /// 1 late state for q01's view.
    #[test]
    fn reports_per_view_counters() {
        let runtime = TestRuntime::new();
        let registry = runtime.metrics_registry();
        let pipeline_ctx = ControllerContext::new(registry.clone()).pipeline_context_with(
            "grp".into(),
            "pipeline".into(),
            0,
            1,
            0,
        );
        let mut node_config = NodeUserConfig::new_processor_config(COLLECTOR_VIEWS_URN);
        node_config.config = serde_json::json!({ "collector_views": FIXTURE });
        let processor = create(&pipeline_ctx, &node_config).expect("q01 loads");
        let processor = ProcessorWrapper::local(
            processor,
            test_node(runtime.config().name.clone()),
            Arc::new(node_config),
            runtime.config(),
        );
        let reporter = runtime.metrics_reporter();
        runtime
            .set_processor(processor)
            .run_test(move |mut ctx| async move {
                let window = (0..3)
                    .flat_map(|s| [(s, T_MS - 3_000, 1.0), (s, T_MS - 1_000, 2.0)])
                    .chain([(0, T_MS - 2_000, f64::NAN)])
                    .collect::<Vec<_>>();
                ctx.process(Message::PData(message(&window))).await.unwrap();
                let next = [
                    (0, T_MS + 1_000, 3.0),
                    (1, T_MS - 500, 4.0),
                    (2, T_MS - 70_000, 5.0),
                ];
                ctx.process(Message::PData(message(&next))).await.unwrap();
                assert_eq!(ctx.drain_pdata().await.len(), 1, "the closed window");
                // The wall clock is long past T: every window closes.
                ctx.process(Message::Control(NodeControlMsg::TimerTick {}))
                    .await
                    .unwrap();
                assert_eq!(ctx.drain_pdata().await.len(), 1, "window and late state");
                ctx.process(Message::Control(NodeControlMsg::CollectTelemetry {
                    metrics_reporter: reporter,
                }))
                .await
                .unwrap();
            })
            // Gives the collection loop time to take the report.
            .validate(|_| async {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await
            });
        let node_id = "1".to_string();
        let expected: BTreeMap<_, _> = [
            ("samples.folded", 8),
            ("samples.beyond_retention", 1),
            ("samples.rejected", 1),
            ("states.emitted", 4),
            ("states.late", 1),
            ("states.delta", 1),
        ]
        .into_iter()
        .map(|(name, value)| ((node_id.clone(), name.to_string()), value))
        .collect();
        assert_eq!(counters(&registry, "processor.collector_views"), expected);
    }
}
