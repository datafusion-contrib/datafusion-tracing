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

use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    common::{DataFusionError, tree_node::TreeNodeRecursion},
    error::Result,
    execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
        Partitioning, PhysicalExpr, PlanProperties, ReplaceChildrenOptions, collect,
        execution_plan::{Boundedness, EmissionType},
        metrics::{
            Count, ExecutionPlanMetricsSet, Metric, MetricBuilder, MetricValue,
            MetricsSet,
        },
        stream::RecordBatchStreamAdapter,
    },
    prelude::SessionContext,
};
use datafusion_tracing::{
    InstrumentationOptions, instrument_with_info_spans,
    metrics_export::{
        ExecutionMetric, MetricsExporter, MetricsSink, OperatorMetricsSnapshot,
    },
};
use futures::{StreamExt, stream};
use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tracing_futures::WithSubscriber as _;
use tracing_subscriber::prelude::*;

fn find_operator<'a>(
    snapshot: &'a [OperatorMetricsSnapshot],
    name: &str,
) -> &'a OperatorMetricsSnapshot {
    snapshot
        .iter()
        .find(|op| op.operator == name)
        .unwrap_or_else(|| panic!("operator {name:?} missing from {snapshot:?}"))
}

fn session_with_metrics_only(exporter: &MetricsExporter) -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rule(exporter.optimizer_rule())
        .build();
    SessionContext::new_with_state(state)
}

#[derive(Debug)]
enum CustomBehavior {
    Rows(usize),
    ExecuteError,
    StreamError,
    TwoBatches,
}

#[derive(Debug)]
struct CustomMetricsExec {
    name: &'static str,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    behavior: CustomBehavior,
    ephemeral_output_batches: bool,
}

impl CustomMetricsExec {
    fn new(name: &'static str, behavior: CustomBehavior) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            name,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            behavior,
            ephemeral_output_batches: false,
        }
    }

    fn with_ephemeral_output_batches(mut self) -> Self {
        self.ephemeral_output_batches = true;
        self
    }

    fn batch(&self, rows: usize) -> RecordBatch {
        let values = Int64Array::from_iter_values(0..rows as i64);
        RecordBatch::try_new(self.schema.clone(), vec![Arc::new(values)]).unwrap()
    }
}

impl DisplayAs for CustomMetricsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

impl ExecutionPlan for CustomMetricsExec {
    fn name(&self) -> &str {
        self.name
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let rows_metric = MetricBuilder::new(&self.metrics).output_rows(partition);
        match self.behavior {
            CustomBehavior::Rows(n) => {
                rows_metric.add(n);
                MetricBuilder::new(&self.metrics)
                    .bytes_counter("bytes_scanned", partition)
                    .add(n * 8);
                let batch = self.batch(n);
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    stream::iter(vec![Ok(batch)]),
                )))
            }
            CustomBehavior::ExecuteError => {
                Err(DataFusionError::Execution("execute failed".to_owned()))
            }
            CustomBehavior::StreamError => Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::iter(vec![Err(DataFusionError::Execution(
                    "stream failed".to_owned(),
                ))]),
            ))),
            CustomBehavior::TwoBatches => {
                rows_metric.add(2);
                let b1 = self.batch(1);
                let b2 = self.batch(1);
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    stream::iter(vec![Ok(b1), Ok(b2)]),
                )))
            }
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut set = self.metrics.clone_inner();
        if self.ephemeral_output_batches {
            let ephemeral = Count::new();
            ephemeral.add(99);
            set.push(Arc::new(Metric::new(
                MetricValue::OutputBatches(ephemeral),
                None,
            )));
        }
        Some(set)
    }
}

#[derive(Default)]
struct CountingLayer(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CountingLayer {
    fn on_new_span(
        &self,
        _: &tracing::span::Attributes<'_>,
        _: &tracing::Id,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn metrics_only_rule_exports_counters_without_creating_tracing_spans() -> Result<()>
{
    let exporter = MetricsExporter::new();
    let span_count = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry()
        .with(tracing::level_filters::LevelFilter::INFO)
        .with(CountingLayer(span_count.clone()));

    async {
        let ctx = session_with_metrics_only(&exporter);
        let batches = ctx
            .sql("SELECT SUM(v) FROM (VALUES (1), (2), (3)) AS t(v)")
            .await?
            .collect()
            .await?;
        assert_eq!(batches.len(), 1);
        Ok::<_, DataFusionError>(())
    }
    .with_subscriber(subscriber)
    .await?;

    assert_eq!(
        span_count.load(Ordering::Relaxed),
        0,
        "metrics-only rule must not create tracing spans even with an active subscriber"
    );

    let snapshot = exporter.snapshot();
    assert!(!snapshot.is_empty());
    let total_rows: u64 = snapshot
        .iter()
        .map(|op| op.value(ExecutionMetric::OutputRows))
        .sum();
    let total_completed: u64 = snapshot
        .iter()
        .map(|op| op.value(ExecutionMetric::StreamsCompleted))
        .sum();
    assert!(total_rows > 0);
    assert!(total_completed > 0);
    Ok(())
}

#[tokio::test]
async fn combined_tracing_and_metrics_export_both_work() -> Result<()> {
    let exporter = MetricsExporter::new();
    let span_count = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry()
        .with(tracing::level_filters::LevelFilter::INFO)
        .with(CountingLayer(span_count.clone()));

    async {
        let options = InstrumentationOptions::builder()
            .record_metrics(true)
            .metrics_exporter(exporter.clone())
            .build();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rule(instrument_with_info_spans!(options: options))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.sql("SELECT 1 + 1").await?.collect().await?;
        Ok::<_, DataFusionError>(())
    }
    .with_subscriber(subscriber)
    .await?;

    assert!(span_count.load(Ordering::Relaxed) > 0);
    let snapshot = exporter.snapshot();
    assert!(
        snapshot
            .iter()
            .any(|op| op.value(ExecutionMetric::OutputRows) > 0)
    );
    Ok(())
}

#[tokio::test]
async fn reused_plan_reports_deltas_and_survives_plan_drop() -> Result<()> {
    let exporter = MetricsExporter::new();
    let rule = exporter.optimizer_rule();
    let inner = Arc::new(CustomMetricsExec::new(
        "ReusedExec",
        CustomBehavior::Rows(5),
    ));
    let weak_inner = Arc::downgrade(&inner);
    let plan = rule.optimize(inner, &Default::default())?;
    let task_ctx = Arc::new(TaskContext::default());

    collect(plan.clone(), task_ctx.clone()).await?;
    let snap1 = exporter.snapshot();
    let op1 = find_operator(&snap1, "ReusedExec");
    assert_eq!(op1.value(ExecutionMetric::OutputRows), 5);
    assert_eq!(op1.value(ExecutionMetric::ScannedBytes), 40);
    assert_eq!(op1.value(ExecutionMetric::StreamsStarted), 1);
    assert_eq!(op1.value(ExecutionMetric::StreamsCompleted), 1);

    // Executing the same plan again increments cumulative native counters from 5 -> 10.
    // Exporter must record +5 (total 10), not +10 (total 15).
    collect(plan.clone(), task_ctx).await?;
    let snap2 = exporter.snapshot();
    let op2 = find_operator(&snap2, "ReusedExec");
    assert_eq!(op2.value(ExecutionMetric::OutputRows), 10);
    assert_eq!(op2.value(ExecutionMetric::ScannedBytes), 80);
    assert_eq!(op2.value(ExecutionMetric::StreamsStarted), 2);
    assert_eq!(op2.value(ExecutionMetric::StreamsCompleted), 2);

    // Dropping the plan must not retain the inner ExecutionPlan, while totals persist.
    drop(plan);
    exporter.collect();
    assert!(weak_inner.upgrade().is_none());
    let snap3 = exporter.snapshot();
    assert_eq!(
        find_operator(&snap3, "ReusedExec").value(ExecutionMetric::OutputRows),
        10
    );
    Ok(())
}

#[tokio::test]
async fn stream_lifecycle_counts_failures_and_cancellations() -> Result<()> {
    let exporter = MetricsExporter::new();
    let rule = exporter.optimizer_rule();
    let task_ctx = Arc::new(TaskContext::default());

    // 1. execute() returns Err
    let exec_err = rule.optimize(
        Arc::new(CustomMetricsExec::new(
            "ExecErrOp",
            CustomBehavior::ExecuteError,
        )),
        &Default::default(),
    )?;
    assert!(exec_err.execute(0, task_ctx.clone()).is_err());

    // 2. stream yields Err
    let stream_err = rule.optimize(
        Arc::new(CustomMetricsExec::new(
            "StreamErrOp",
            CustomBehavior::StreamError,
        )),
        &Default::default(),
    )?;
    assert!(collect(stream_err, task_ctx.clone()).await.is_err());

    // 3. stream dropped before end-of-stream (cancelled)
    let cancelled = rule.optimize(
        Arc::new(CustomMetricsExec::new(
            "CancelOp",
            CustomBehavior::TwoBatches,
        )),
        &Default::default(),
    )?;
    let mut s = cancelled.execute(0, task_ctx)?;
    assert!(s.next().await.is_some());
    drop(s);

    let snapshot = exporter.snapshot();
    let op_exec = find_operator(&snapshot, "ExecErrOp");
    assert_eq!(op_exec.value(ExecutionMetric::StreamsStarted), 1);
    assert_eq!(op_exec.value(ExecutionMetric::StreamsFailed), 1);
    assert_eq!(op_exec.value(ExecutionMetric::StreamsCompleted), 0);
    assert_eq!(op_exec.value(ExecutionMetric::StreamsCancelled), 0);

    let op_stream = find_operator(&snapshot, "StreamErrOp");
    assert_eq!(op_stream.value(ExecutionMetric::StreamsStarted), 1);
    assert_eq!(op_stream.value(ExecutionMetric::StreamsFailed), 1);
    assert_eq!(op_stream.value(ExecutionMetric::StreamsCompleted), 0);

    let op_cancel = find_operator(&snapshot, "CancelOp");
    assert_eq!(op_cancel.value(ExecutionMetric::StreamsStarted), 1);
    assert_eq!(op_cancel.value(ExecutionMetric::StreamsCancelled), 1);
    assert_eq!(op_cancel.value(ExecutionMetric::StreamsCompleted), 0);
    assert_eq!(op_cancel.value(ExecutionMetric::OutputRows), 2);
    Ok(())
}

#[tokio::test]
async fn ephemeral_metrics_are_skipped_while_stable_metrics_are_exported() -> Result<()> {
    let exporter = MetricsExporter::new();
    let rule = exporter.optimizer_rule();
    let plan = rule.optimize(
        Arc::new(
            CustomMetricsExec::new("MixedMetricsOp", CustomBehavior::Rows(7))
                .with_ephemeral_output_batches(),
        ),
        &Default::default(),
    )?;

    collect(plan.clone(), Arc::new(TaskContext::default())).await?;
    let snap1 = exporter.snapshot();
    let snap2 = exporter.snapshot();

    let op1 = find_operator(&snap1, "MixedMetricsOp");
    let op2 = find_operator(&snap2, "MixedMetricsOp");
    assert_eq!(op1.value(ExecutionMetric::OutputRows), 7);
    assert_eq!(op2.value(ExecutionMetric::OutputRows), 7);
    // Ephemeral OutputBatches (strong_count == 1) is skipped rather than double-counted.
    assert_eq!(op1.value(ExecutionMetric::OutputBatches), 0);
    assert_eq!(op2.value(ExecutionMetric::OutputBatches), 0);
    Ok(())
}

#[tokio::test]
async fn custom_sink_receives_exact_deltas_matching_snapshot() -> Result<()> {
    #[derive(Default)]
    struct MapSink(Mutex<HashMap<(ExecutionMetric, String), u64>>);

    impl MetricsSink for MapSink {
        fn add_counter(&self, metric: ExecutionMetric, operator: &str, delta: u64) {
            *self
                .0
                .lock()
                .unwrap()
                .entry((metric, operator.to_owned()))
                .or_default() += delta;
        }
    }

    let sink = Arc::new(MapSink::default());
    let exporter = MetricsExporter::with_sink(sink.clone());

    let ctx = session_with_metrics_only(&exporter);
    ctx.sql("SELECT SUM(v) FROM (VALUES (10), (20), (30)) AS t(v)")
        .await?
        .collect()
        .await?;

    let snapshot = exporter.snapshot();
    let totals = sink.0.lock().unwrap();
    for op in &snapshot {
        for (metric, value) in op.counters() {
            let sink_value = totals
                .get(&(metric, op.operator.clone()))
                .copied()
                .unwrap_or(0);
            assert_eq!(
                sink_value, value,
                "mismatch for {metric:?} on {}",
                op.operator
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn wrapper_delegation_preserves_export_without_double_counting() -> Result<()> {
    let exporter = MetricsExporter::new();
    let rule = exporter.optimizer_rule();
    let plan = rule.optimize(
        Arc::new(CustomMetricsExec::new(
            "DelegatedExec",
            CustomBehavior::Rows(4),
        )),
        &Default::default(),
    )?;
    let task_ctx = Arc::new(TaskContext::default());

    collect(plan.clone(), task_ctx.clone()).await?;
    let rewritten = plan.replace_children(
        vec![],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    collect(rewritten, task_ctx).await?;

    let snapshot = exporter.snapshot();
    let op = find_operator(&snapshot, "DelegatedExec");
    assert_eq!(op.value(ExecutionMetric::OutputRows), 8);
    assert_eq!(op.value(ExecutionMetric::StreamsCompleted), 2);
    Ok(())
}

#[tokio::test]
async fn shared_exporter_aggregates_across_concurrent_sessions() -> Result<()> {
    let exporter = MetricsExporter::new();
    let mut handles = Vec::new();
    for _ in 0..4 {
        let exporter = exporter.clone();
        handles.push(tokio::spawn(async move {
            let ctx = session_with_metrics_only(&exporter);
            ctx.sql("SELECT 1").await?.collect().await?;
            Ok::<_, DataFusionError>(())
        }));
    }
    for handle in handles {
        handle.await.unwrap()?;
    }

    let snapshot = exporter.snapshot();
    let placeholder = find_operator(&snapshot, "PlaceholderRowExec");
    assert_eq!(placeholder.value(ExecutionMetric::StreamsCompleted), 4);
    Ok(())
}

#[cfg(feature = "prometheus")]
#[tokio::test]
async fn prometheus_collector_exports_valid_openmetrics_from_sql() -> Result<()> {
    use datafusion_tracing::metrics_export::PrometheusMetricsCollector;
    use prometheus_client::{encoding::text::encode, registry::Registry};

    let exporter = MetricsExporter::new();
    let mut registry = Registry::default();
    registry
        .register_collector(Box::new(PrometheusMetricsCollector::new(exporter.clone())));

    let ctx = session_with_metrics_only(&exporter);
    ctx.sql("SELECT SUM(v) FROM (VALUES (1), (2), (3)) AS t(v)")
        .await?
        .collect()
        .await?;

    let mut output = String::new();
    encode(&mut output, &registry).unwrap();
    assert!(output.contains("# TYPE datafusion_operator_output_rows counter\n"));
    assert!(output.contains("datafusion_operator_streams_completed_total{operator=\""));
    assert!(output.ends_with("# EOF\n"));
    Ok(())
}
