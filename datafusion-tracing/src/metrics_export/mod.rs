// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

//! Backend-independent execution metrics export, typed snapshots, and optional adapters.
//!
//! Create a [`MetricsExporter`] and attach it either:
//! - Standalone (no tracing spans) via [`MetricsExporter::optimizer_rule`], or
//! - Together with tracing spans via [`InstrumentationOptions::builder().metrics_exporter(...)`](crate::InstrumentationOptions).
//!
//! Share a single [`MetricsExporter`] across sessions to aggregate their counters.
//! Call [`MetricsExporter::collect`] before scraping a push backend, or use
//! [`MetricsExporter::snapshot`] (or `PrometheusMetricsCollector` with the `prometheus`
//! feature) which collects automatically.
//! Completed totals survive plan destruction without retaining physical plans.

use crate::exec_instrument_rule::new_metrics_only_rule;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::{
    ExecutionPlan,
    metrics::{Metric, MetricValue},
};
use std::{
    borrow::Cow,
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

#[cfg(any(feature = "metrics", feature = "opentelemetry", feature = "prometheus"))]
mod backends;
#[cfg(feature = "opentelemetry")]
pub use backends::OpenTelemetryMetricsSink;
#[cfg(feature = "prometheus")]
pub use backends::PrometheusMetricsCollector;
#[cfg(feature = "metrics")]
pub use backends::RecorderMetricsSink;

/// The unit of an [`ExecutionMetric`], independent of any export protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetricUnit {
    /// A count of rows, batches, spills, or streams.
    Count,
    /// Bytes.
    Bytes,
    /// Nanoseconds (integer units preserve sub-second compute time in all backends).
    Nanoseconds,
}

/// Cumulative execution counters exported per DataFusion operator name.
///
/// Native operator counters are summed across partitions, native labels, and
/// plan nodes sharing the same operator name. Stream lifecycle counters track
/// individual partition executions (`ExecutionPlan::execute` calls), not queries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExecutionMetric {
    /// Rows emitted by operators, including intermediate rows.
    OutputRows,
    /// Record batches emitted by operators.
    OutputBatches,
    /// Native operator output bytes.
    OutputBytes,
    /// Native bytes scanned from data sources (e.g. Parquet scans).
    ScannedBytes,
    /// Native operator spill events.
    SpillCount,
    /// Native rows spilled to disk.
    SpilledRows,
    /// Native bytes spilled to disk.
    SpilledBytes,
    /// Native elapsed compute time, in nanoseconds.
    ElapsedCompute,
    /// Calls to an instrumented operator's `execute` method.
    StreamsStarted,
    /// Partition streams that reached end-of-stream before any error.
    StreamsCompleted,
    /// `execute` calls or streams that returned an error.
    StreamsFailed,
    /// Partition streams dropped before yielding an error or end-of-stream.
    StreamsCancelled,
}

impl ExecutionMetric {
    /// All supported counters, in a stable order.
    pub const ALL: &'static [Self] = &[
        Self::OutputRows,
        Self::OutputBatches,
        Self::OutputBytes,
        Self::ScannedBytes,
        Self::SpillCount,
        Self::SpilledRows,
        Self::SpilledBytes,
        Self::ElapsedCompute,
        Self::StreamsStarted,
        Self::StreamsCompleted,
        Self::StreamsFailed,
        Self::StreamsCancelled,
    ];

    pub(crate) const COUNT: usize = Self::ALL.len();

    /// Complete metric name including unit and `_total` counter suffix.
    pub const fn name(self) -> &'static str {
        match self {
            Self::OutputRows => "datafusion_operator_output_rows_total",
            Self::OutputBatches => "datafusion_operator_output_batches_total",
            Self::OutputBytes => "datafusion_operator_output_bytes_total",
            Self::ScannedBytes => "datafusion_operator_scanned_bytes_total",
            Self::SpillCount => "datafusion_operator_spills_total",
            Self::SpilledRows => "datafusion_operator_spilled_rows_total",
            Self::SpilledBytes => "datafusion_operator_spilled_bytes_total",
            Self::ElapsedCompute => {
                "datafusion_operator_elapsed_compute_nanoseconds_total"
            }
            Self::StreamsStarted => "datafusion_operator_streams_started_total",
            Self::StreamsCompleted => "datafusion_operator_streams_completed_total",
            Self::StreamsFailed => "datafusion_operator_streams_failed_total",
            Self::StreamsCancelled => "datafusion_operator_streams_cancelled_total",
        }
    }

    /// Human-readable description suitable for backend metric metadata.
    pub const fn description(self) -> &'static str {
        match self {
            Self::OutputRows => "Rows emitted by operators, including intermediate rows",
            Self::OutputBatches => "Record batches emitted by operators",
            Self::OutputBytes => "Native operator output bytes",
            Self::ScannedBytes => "Native bytes scanned from data sources",
            Self::SpillCount => "Native operator spill events",
            Self::SpilledRows => "Native rows spilled to disk",
            Self::SpilledBytes => "Native bytes spilled to disk",
            Self::ElapsedCompute => {
                "Native operator elapsed compute time in nanoseconds, including descheduling"
            }
            Self::StreamsStarted => "Operator partition execution attempts",
            Self::StreamsCompleted => {
                "Operator streams that reached end-of-stream before an error"
            }
            Self::StreamsFailed => {
                "Operator execution attempts or streams that returned an error"
            }
            Self::StreamsCancelled => {
                "Operator streams dropped before an error or end-of-stream"
            }
        }
    }

    /// The unit of this counter.
    pub const fn unit(self) -> MetricUnit {
        match self {
            Self::OutputBytes | Self::ScannedBytes | Self::SpilledBytes => {
                MetricUnit::Bytes
            }
            Self::ElapsedCompute => MetricUnit::Nanoseconds,
            _ => MetricUnit::Count,
        }
    }

    pub(crate) const fn index(self) -> usize {
        self as usize
    }
}

/// Receives positive counter increments for an application-selected metrics backend.
///
/// Calls can occur concurrently during [`MetricsExporter::collect`] or stream/plan
/// destruction. Implementations must be thread-safe, fast, non-blocking, and must
/// not panic or call back into [`MetricsExporter::collect`] / [`MetricsExporter::snapshot`].
/// No exporter locks are held when calling a sink. Increments may arrive out of order
/// and must be accumulated as deltas.
pub trait MetricsSink: Send + Sync {
    /// Add a positive `delta` to the named operator counter.
    fn add_counter(&self, metric: ExecutionMetric, operator: &str, delta: u64);
}

impl<T: MetricsSink + ?Sized> MetricsSink for Arc<T> {
    fn add_counter(&self, metric: ExecutionMetric, operator: &str, delta: u64) {
        (**self).add_counter(metric, operator, delta);
    }
}

/// Cumulative counter values for one operator label at the time of a [`MetricsExporter::snapshot`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorMetricsSnapshot {
    /// Canonicalized operator label (bounded in length and cardinality).
    pub operator: String,
    counters: [u64; ExecutionMetric::COUNT],
}

impl OperatorMetricsSnapshot {
    /// Returns the cumulative value of `metric`.
    pub fn value(&self, metric: ExecutionMetric) -> u64 {
        self.counters[metric.index()]
    }

    /// Iterates over all counters and their cumulative values in [`ExecutionMetric::ALL`] order.
    pub fn counters(&self) -> impl Iterator<Item = (ExecutionMetric, u64)> + '_ {
        ExecutionMetric::ALL
            .iter()
            .copied()
            .map(|metric| (metric, self.value(metric)))
    }
}

/// Collects cumulative DataFusion execution counters independently of tracing spans.
///
/// Native operator counters are refreshed on [`collect`](Self::collect),
/// [`snapshot`](Self::snapshot), and when an instrumented plan's final wrapper/stream
/// owner drops. Stream lifecycle counters are updated immediately. Neither collection
/// nor export inspects native metrics on the per-batch hot path.
///
/// Custom [`ExecutionPlan`] implementations must return stable `Arc<Metric>`
/// registrations from [`ExecutionPlan::metrics`] (as `ExecutionPlanMetricsSet::clone_inner()`
/// does). Ephemeral registrations with no external owner (`Arc::strong_count == 1`) are
/// skipped to prevent double-counting across scrapes.
#[derive(Clone)]
pub struct MetricsExporter {
    inner: Arc<ExporterState>,
}

impl fmt::Debug for MetricsExporter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsExporter").finish_non_exhaustive()
    }
}

impl Default for MetricsExporter {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsExporter {
    /// Maximum number of distinct operator labels before overflowing to `"__other__"`.
    pub const MAX_OPERATORS: usize = 128;

    const MAX_LABEL_BYTES: usize = 128;

    /// Creates a collector for typed snapshots and pull-based adapters (e.g. Prometheus).
    pub fn new() -> Self {
        Self::create(None)
    }

    /// Creates a collector that also forwards counter increments to `sink`.
    pub fn with_sink(sink: impl MetricsSink + 'static) -> Self {
        Self::create(Some(Arc::new(sink)))
    }

    fn create(sink: Option<Arc<dyn MetricsSink>>) -> Self {
        Self {
            inner: Arc::new(ExporterState {
                sink,
                operators: RwLock::new(HashMap::new()),
                plans: Mutex::new(HashMap::new()),
                sources: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Returns a [`PhysicalOptimizerRule`] that exports execution metrics without
    /// creating any tracing spans.
    ///
    /// Use this when you want metrics export only—even if your application has a
    /// tracing subscriber enabled for other components. To combine tracing spans
    /// and metrics export in a single wrapper, pass this exporter via
    /// [`InstrumentationOptions::builder().metrics_exporter(...)`](crate::InstrumentationOptions)
    /// to an `instrument_with_*_spans!` macro instead.
    pub fn optimizer_rule(&self) -> Arc<dyn PhysicalOptimizerRule + Send + Sync> {
        new_metrics_only_rule(self.clone())
    }

    /// Discovers and samples native counters of all currently tracked plans, then
    /// samples and retires registrations whose owning plans have been dropped.
    ///
    /// Safe to call concurrently from multiple threads.
    pub fn collect(&self) {
        let plans: Vec<_> = self
            .inner
            .plans
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for plan in plans {
            plan.discover();
        }

        let sources: Vec<_> = self
            .inner
            .sources
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for source in &sources {
            source.sample();
        }
        self.retire_sources(&sources);
    }

    /// Collects latest native counters and returns cumulative snapshots sorted by operator name.
    pub fn snapshot(&self) -> Vec<OperatorMetricsSnapshot> {
        self.collect();
        let mut snapshots: Vec<_> = self
            .inner
            .operators
            .read()
            .unwrap()
            .values()
            .map(|operator| OperatorMetricsSnapshot {
                operator: operator.name.clone(),
                counters: std::array::from_fn(|i| {
                    operator.counters[i].load(Ordering::Relaxed)
                }),
            })
            .collect();
        snapshots.sort_unstable_by(|a, b| a.operator.cmp(&b.operator));
        snapshots
    }

    pub(crate) fn track(&self, inner: Arc<dyn ExecutionPlan>) -> Arc<PlanMetrics> {
        let operator = self.operator(inner.name());
        let plan = Arc::new(PlanMetrics {
            inner: Some(inner),
            exporter: self.clone(),
            operator,
        });
        let key = Arc::as_ptr(&plan) as usize;
        self.inner
            .plans
            .lock()
            .unwrap()
            .insert(key, Arc::downgrade(&plan));
        plan
    }

    fn operator(&self, name: &str) -> Arc<OperatorState> {
        // `sanitize_operator_label` returns `Cow::Borrowed` for standard ASCII
        // operator names, keeping the common read-lock lookup allocation-free.
        let canonical = sanitize_operator_label(name);
        if let Some(operator) =
            self.inner.operators.read().unwrap().get(canonical.as_ref())
        {
            return operator.clone();
        }

        let mut operators = self.inner.operators.write().unwrap();
        if let Some(operator) = operators.get(canonical.as_ref()) {
            return operator.clone();
        }
        let label = if operators.len() >= Self::MAX_OPERATORS {
            "__other__"
        } else {
            canonical.as_ref()
        };
        operators
            .entry(label.to_owned())
            .or_insert_with(|| {
                Arc::new(OperatorState {
                    name: label.to_owned(),
                    counters: std::array::from_fn(|_| AtomicU64::new(0)),
                    sink: self.inner.sink.clone(),
                })
            })
            .clone()
    }

    fn register_sources(
        &self,
        operator: &Arc<OperatorState>,
        discovered: impl IntoIterator<Item = (Arc<Metric>, ExecutionMetric)>,
    ) -> Vec<Arc<MetricSource>> {
        let mut iter = discovered.into_iter().peekable();
        if iter.peek().is_none() {
            return Vec::new();
        }
        let mut sources = self.inner.sources.lock().unwrap();
        iter.map(|(metric, kind)| {
            let key = Arc::as_ptr(&metric) as usize;
            sources
                .entry(key)
                .or_insert_with(|| {
                    Arc::new(MetricSource {
                        metric,
                        kind,
                        operator: operator.clone(),
                        previous: AtomicUsize::new(0),
                    })
                })
                .clone()
        })
        .collect()
    }

    fn retire_sources(&self, candidates: &[Arc<MetricSource>]) {
        if candidates.is_empty() {
            return;
        }
        let retired = {
            let mut sources = self.inner.sources.lock().unwrap();
            let mut retired = Vec::new();
            for source in candidates {
                // Keep the Arc<Metric> until no external owner can return it again.
                // This also prevents heap address reuse from aliasing a live checkpoint.
                if Arc::strong_count(&source.metric) == 1
                    && let Some(removed) =
                        sources.remove(&(Arc::as_ptr(&source.metric) as usize))
                {
                    retired.push(removed);
                }
            }
            retired
        };
        for source in retired {
            // Capture any final update made between the prior sample and retirement.
            source.sample();
        }
    }
}

struct ExporterState {
    sink: Option<Arc<dyn MetricsSink>>,
    operators: RwLock<HashMap<String, Arc<OperatorState>>>,
    plans: Mutex<HashMap<usize, Weak<PlanMetrics>>>,
    sources: Mutex<HashMap<usize, Arc<MetricSource>>>,
}

fn sanitize_operator_label(name: &str) -> Cow<'_, str> {
    let is_clean = name.len() <= MetricsExporter::MAX_LABEL_BYTES
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if is_clean {
        return Cow::Borrowed(name);
    }
    let end = name.floor_char_boundary(MetricsExporter::MAX_LABEL_BYTES);
    Cow::Owned(
        name[..end]
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect(),
    )
}

pub(crate) struct OperatorState {
    name: String,
    counters: [AtomicU64; ExecutionMetric::COUNT],
    sink: Option<Arc<dyn MetricsSink>>,
}

impl OperatorState {
    pub(crate) fn add(&self, metric: ExecutionMetric, delta: u64) {
        if delta == 0 {
            return;
        }
        self.counters[metric.index()].fetch_add(delta, Ordering::Relaxed);
        if let Some(sink) = &self.sink {
            sink.add_counter(metric, &self.name, delta);
        }
    }
}

/// Tracks one instrumented plan node; held strongly by `InstrumentedExec` and its
/// active streams, and weakly by `MetricsExporter`.
pub(crate) struct PlanMetrics {
    inner: Option<Arc<dyn ExecutionPlan>>,
    exporter: MetricsExporter,
    operator: Arc<OperatorState>,
}

impl PlanMetrics {
    pub(crate) fn exporter(&self) -> MetricsExporter {
        self.exporter.clone()
    }

    pub(crate) fn add(&self, metric: ExecutionMetric) {
        self.operator.add(metric, 1);
    }

    fn discover(&self) -> Vec<Arc<MetricSource>> {
        let Some(metrics) = self.inner.as_ref().and_then(|plan| plan.metrics()) else {
            return Vec::new();
        };
        // Only register metrics with a stable external owner (strong_count > 1).
        // Ephemeral snapshots rebuilt on every `metrics()` call have strong_count == 1
        // and would double-count on repeated collections.
        let stable_counters = metrics.iter().filter_map(|metric| {
            let (kind, _) = native_counter(metric.value())?;
            (Arc::strong_count(metric) > 1).then(|| (metric.clone(), kind))
        });
        self.exporter
            .register_sources(&self.operator, stable_counters)
    }
}

impl Drop for PlanMetrics {
    fn drop(&mut self) {
        let key = std::ptr::from_ref(self) as usize;
        self.exporter.inner.plans.lock().unwrap().remove(&key);
        let sources = self.discover();
        // Release the plan before sampling so any Drop finalizers on the plan
        // can update native counters while MetricSource still holds Arc<Metric>.
        drop(self.inner.take());
        for source in &sources {
            source.sample();
        }
        self.exporter.retire_sources(&sources);
    }
}

struct MetricSource {
    metric: Arc<Metric>,
    kind: ExecutionMetric,
    operator: Arc<OperatorState>,
    previous: AtomicUsize,
}

impl MetricSource {
    fn sample(&self) {
        let mut prev = self.previous.load(Ordering::Acquire);
        loop {
            let Some((_, current)) = native_counter(self.metric.value()) else {
                return;
            };
            let delta = current.wrapping_sub(prev);
            if delta == 0 {
                return;
            }
            match self.previous.compare_exchange_weak(
                prev,
                current,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.operator.add(self.kind, delta as u64);
                    return;
                }
                Err(observed) => prev = observed,
            }
        }
    }
}

fn native_counter(value: &MetricValue) -> Option<(ExecutionMetric, usize)> {
    let (kind, value) = match value {
        MetricValue::OutputRows(v) => (ExecutionMetric::OutputRows, v.value()),
        MetricValue::OutputBatches(v) => (ExecutionMetric::OutputBatches, v.value()),
        MetricValue::OutputBytes(v) => (ExecutionMetric::OutputBytes, v.value()),
        MetricValue::SpillCount(v) => (ExecutionMetric::SpillCount, v.value()),
        MetricValue::SpilledRows(v) => (ExecutionMetric::SpilledRows, v.value()),
        MetricValue::SpilledBytes(v) => (ExecutionMetric::SpilledBytes, v.value()),
        MetricValue::ElapsedCompute(v) => (ExecutionMetric::ElapsedCompute, v.value()),
        MetricValue::Count { name, count } if name == "bytes_scanned" => {
            (ExecutionMetric::ScannedBytes, count.value())
        }
        _ => return None,
    };
    Some((kind, value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_plan::metrics::Count;
    use std::collections::HashSet;

    fn output_rows(count: &Count) -> Arc<Metric> {
        Arc::new(Metric::new(MetricValue::OutputRows(count.clone()), None))
    }

    fn rows(operator: &OperatorState) -> u64 {
        operator.counters[ExecutionMetric::OutputRows.index()].load(Ordering::Relaxed)
    }

    #[test]
    fn counter_schema_has_unique_portable_names_and_descriptions() {
        let mut names = HashSet::new();
        for &metric in ExecutionMetric::ALL {
            let name = metric.name();
            assert!(names.insert(name), "duplicate metric name: {name}");
            assert!(name.starts_with("datafusion_operator_"));
            assert!(name.ends_with("_total"));
            assert!(name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
            assert!(!metric.description().is_empty());
        }
    }

    #[test]
    fn operator_labels_are_canonicalized_and_cardinality_bounded() {
        let exporter = MetricsExporter::new();

        let sanitized = exporter.operator("Custom\"Exec\\\n");
        assert_eq!(sanitized.name, "Custom_Exec__");

        let long_name = "a".repeat(200);
        let truncated = exporter.operator(&long_name);
        assert_eq!(truncated.name.len(), MetricsExporter::MAX_LABEL_BYTES);

        for i in 0..MetricsExporter::MAX_OPERATORS {
            exporter.operator(&format!("Op_{i}"));
        }
        let overflow = exporter.operator("OverflowOp");
        assert_eq!(overflow.name, "__other__");
    }

    #[test]
    fn shared_checkpoint_survives_rewrap_and_retires_when_owner_drops() {
        let exporter = MetricsExporter::new();
        let operator = exporter.operator("ProjectionExec");
        let count = Count::new();
        count.add(7);
        let metric = output_rows(&count);

        let source = exporter
            .register_sources(&operator, [(metric.clone(), ExecutionMetric::OutputRows)])
            .pop()
            .unwrap();
        let weak_source = Arc::downgrade(&source);
        source.sample();
        drop(source);

        exporter.collect();
        assert_eq!(rows(&operator), 7);
        assert_eq!(exporter.inner.sources.lock().unwrap().len(), 1);

        let rewrapped = exporter
            .register_sources(&operator, [(metric.clone(), ExecutionMetric::OutputRows)])
            .pop()
            .unwrap();
        assert!(Arc::ptr_eq(&rewrapped, &weak_source.upgrade().unwrap()));
        rewrapped.sample();
        assert_eq!(rows(&operator), 7);

        count.add(11);
        rewrapped.sample();
        assert_eq!(rows(&operator), 18);

        drop(rewrapped);
        drop(metric);
        exporter.collect();
        assert!(weak_source.upgrade().is_none());
        assert!(exporter.inner.sources.lock().unwrap().is_empty());
        assert_eq!(rows(&operator), 18);
    }

    #[test]
    fn native_counter_wraparound_preserves_increment() {
        let exporter = MetricsExporter::new();
        let operator = exporter.operator("WrappingExec");
        let count = Count::new();
        count.add(usize::MAX - 3);
        let metric = output_rows(&count);
        let source = exporter
            .register_sources(&operator, [(metric.clone(), ExecutionMetric::OutputRows)])
            .pop()
            .unwrap();

        source.previous.store(count.value(), Ordering::Relaxed);
        count.add(9);
        assert_eq!(count.value(), 5);
        source.sample();
        assert_eq!(rows(&operator), 9);
        source.sample();
        assert_eq!(rows(&operator), 9);
    }

    #[test]
    fn retirement_captures_final_update() {
        let exporter = MetricsExporter::new();
        let operator = exporter.operator("FinalizingExec");
        let count = Count::new();
        count.add(11);
        let metric = output_rows(&count);
        let weak_metric = Arc::downgrade(&metric);
        let source = exporter
            .register_sources(&operator, [(metric.clone(), ExecutionMetric::OutputRows)])
            .pop()
            .unwrap();

        source.sample();
        assert_eq!(rows(&operator), 11);

        count.add(5);
        drop(metric);
        exporter.retire_sources(std::slice::from_ref(&source));
        assert_eq!(rows(&operator), 16);
        assert!(exporter.inner.sources.lock().unwrap().is_empty());

        drop(source);
        assert!(weak_metric.upgrade().is_none());
        exporter.collect();
        assert_eq!(rows(&operator), 16);
    }

    #[test]
    fn tracked_plan_entry_is_removed_on_drop() {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::physical_plan::empty::EmptyExec;

        let exporter = MetricsExporter::new();
        let inner: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let tracked = exporter.track(inner);
        assert_eq!(exporter.inner.plans.lock().unwrap().len(), 1);
        drop(tracked);
        assert!(exporter.inner.plans.lock().unwrap().is_empty());
    }
}
