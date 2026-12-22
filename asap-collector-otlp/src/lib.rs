//! How the ASAP collector's OTLP is read, in one place for the collector
//! and every receiver of its OTLP, with no planner types:
//!
//! - [`prometheus_labels`]: a series' Prometheus labels from its OTLP
//!   attributes, with the golden table both sides test.
//! - [`metadata`]: the metric metadata and attribute keys of a view state,
//!   and its metric name `<source metric>.asap_view.<node id>`.
//!
//! `asap-collector-contract` re-exports both modules.

pub mod metadata;
pub mod prometheus_labels;
