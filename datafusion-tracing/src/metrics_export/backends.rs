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

#[cfg(feature = "prometheus")]
pub use prometheus::PrometheusMetricsCollector;
#[cfg(feature = "metrics")]
pub use recorder::RecorderMetricsSink;
#[cfg(feature = "opentelemetry")]
pub use telemetry::OpenTelemetryMetricsSink;

#[cfg(feature = "prometheus")]
mod prometheus {
    use super::super::{ExecutionMetric, MetricUnit, MetricsExporter};
    use prometheus_client::collector::Collector;
    use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
    use prometheus_client::metrics::MetricType;
    use prometheus_client::metrics::counter::ConstCounter;
    use prometheus_client::registry::Unit;

    /// Pull-based OpenMetrics / Prometheus collector backed by a [`MetricsExporter`].
    ///
    /// Available with the `prometheus` feature. Register with
    /// `prometheus_client::registry::Registry::register_collector`. Each scrape
    /// takes a single [`MetricsExporter::snapshot`]; use a sub-registry to attach
    /// static application labels or prefixes.
    #[derive(Clone, Debug)]
    pub struct PrometheusMetricsCollector {
        exporter: MetricsExporter,
    }

    impl PrometheusMetricsCollector {
        /// Creates a collector reading from `exporter`.
        pub fn new(exporter: MetricsExporter) -> Self {
            Self { exporter }
        }
    }

    /// Returns the OpenMetrics descriptor base name (without unit or `_total` suffix)
    /// and optional unit; `prometheus-client` appends `_{unit}_total` automatically.
    fn descriptor(metric: ExecutionMetric) -> (&'static str, Option<Unit>) {
        let base_name = match metric {
            ExecutionMetric::OutputRows => "datafusion_operator_output_rows",
            ExecutionMetric::OutputBatches => "datafusion_operator_output_batches",
            ExecutionMetric::OutputBytes => "datafusion_operator_output",
            ExecutionMetric::ScannedBytes => "datafusion_operator_scanned",
            ExecutionMetric::SpillCount => "datafusion_operator_spills",
            ExecutionMetric::SpilledRows => "datafusion_operator_spilled_rows",
            ExecutionMetric::SpilledBytes => "datafusion_operator_spilled",
            ExecutionMetric::ElapsedCompute => "datafusion_operator_elapsed_compute",
            ExecutionMetric::StreamsStarted => "datafusion_operator_streams_started",
            ExecutionMetric::StreamsCompleted => "datafusion_operator_streams_completed",
            ExecutionMetric::StreamsFailed => "datafusion_operator_streams_failed",
            ExecutionMetric::StreamsCancelled => "datafusion_operator_streams_cancelled",
        };
        let unit = match metric.unit() {
            MetricUnit::Count => None,
            MetricUnit::Bytes => Some(Unit::Bytes),
            MetricUnit::Nanoseconds => Some(Unit::Other("nanoseconds".to_owned())),
        };
        (base_name, unit)
    }

    impl Collector for PrometheusMetricsCollector {
        fn encode(
            &self,
            mut encoder: DescriptorEncoder<'_>,
        ) -> Result<(), std::fmt::Error> {
            let snapshot = self.exporter.snapshot();
            for &metric in ExecutionMetric::ALL {
                let (base_name, unit) = descriptor(metric);
                let mut family = encoder.encode_descriptor(
                    base_name,
                    metric.description(),
                    unit.as_ref(),
                    MetricType::Counter,
                )?;
                for operator in &snapshot {
                    ConstCounter::new(operator.value(metric)).encode(
                        family
                            .encode_family(&[("operator", operator.operator.as_str())])?,
                    )?;
                }
            }
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use datafusion::physical_plan::metrics::{Count, Metric, MetricValue};
        use prometheus_client::encoding::text::encode;
        use prometheus_client::registry::Registry;
        use std::sync::Arc;

        #[test]
        fn encodes_names_types_units_and_u64_precision() {
            let exporter = MetricsExporter::new();
            let operator = exporter.operator("ProjectionExec");
            let large_value = (1_u64 << 53) + 1;
            for &metric in ExecutionMetric::ALL {
                operator.add(metric, large_value);
                operator.add(metric, 2);
            }
            let mut registry = Registry::default();
            registry
                .register_collector(Box::new(PrometheusMetricsCollector::new(exporter)));

            let mut output = String::new();
            encode(&mut output, &registry).unwrap();
            for &metric in ExecutionMetric::ALL {
                let family_name = metric.name().trim_end_matches("_total");
                assert!(output.contains(&format!("# TYPE {family_name} counter\n")));
                assert!(output.contains(&format!(
                    "# HELP {family_name} {}\n",
                    metric.description()
                )));
                assert!(output.contains(&format!(
                    "{}{{operator=\"ProjectionExec\"}} {}\n",
                    metric.name(),
                    large_value + 2
                )));
                match metric.unit() {
                    MetricUnit::Count => {}
                    MetricUnit::Bytes => {
                        assert!(output.contains(&format!("# UNIT {family_name} bytes\n")))
                    }
                    MetricUnit::Nanoseconds => assert!(
                        output.contains(&format!("# UNIT {family_name} nanoseconds\n"))
                    ),
                }
            }
            assert!(output.ends_with("# EOF\n"));
        }

        #[test]
        fn respects_registry_prefix_and_refreshes_each_scrape() {
            let exporter = MetricsExporter::new();
            let operator = exporter.operator("ProjectionExec");
            let count = Count::new();
            let registration =
                Arc::new(Metric::new(MetricValue::OutputRows(count.clone()), Some(0)));
            exporter.register_sources(
                &operator,
                [(registration.clone(), ExecutionMetric::OutputRows)],
            );

            let mut registry = Registry::with_prefix("service");
            registry
                .register_collector(Box::new(PrometheusMetricsCollector::new(exporter)));

            count.add(3);
            let mut output = String::new();
            encode(&mut output, &registry).unwrap();
            assert!(output.contains(
                "service_datafusion_operator_output_rows_total{operator=\"ProjectionExec\"} 3\n"
            ));

            count.add(4);
            output.clear();
            encode(&mut output, &registry).unwrap();
            assert!(output.contains(
                "service_datafusion_operator_output_rows_total{operator=\"ProjectionExec\"} 7\n"
            ));
            drop(registration);
        }

        #[test]
        fn encodes_sanitized_operator_labels() {
            let exporter = MetricsExporter::new();
            exporter
                .operator("Custom\"Exec\\\n")
                .add(ExecutionMetric::OutputRows, 3);
            let mut registry = Registry::default();
            registry
                .register_collector(Box::new(PrometheusMetricsCollector::new(exporter)));
            let mut output = String::new();
            encode(&mut output, &registry).unwrap();
            assert!(output.contains(
                "datafusion_operator_output_rows_total{operator=\"Custom_Exec__\"} 3\n"
            ));
        }
    }
}

#[cfg(feature = "metrics")]
mod recorder {
    use super::super::{ExecutionMetric, MetricUnit, MetricsSink};
    use ::metrics::{Counter, Key, Label, Level, Metadata, Recorder, Unit};
    use std::collections::{HashMap, HashSet};
    use std::fmt::{self, Debug};
    use std::sync::{Arc, RwLock};

    type OperatorCounters = [Counter; ExecutionMetric::COUNT];

    /// [`MetricsSink`] adapter for the `metrics` crate.
    ///
    /// Available with the `metrics` feature. Use [`RecorderMetricsSink::global`]
    /// to emit to the active global (or thread-local) recorder, or
    /// [`RecorderMetricsSink::new`] to target an explicit application-owned
    /// recorder without consulting global state.
    ///
    /// On first observation of an operator, all counters are initialized to zero
    /// so error and cancellation series exist before the first failure.
    pub struct RecorderMetricsSink {
        target: RecorderTarget,
        static_labels: Vec<Label>,
    }

    enum RecorderTarget {
        Global {
            initialized: RwLock<HashSet<String>>,
        },
        Explicit {
            recorder: Arc<dyn Recorder + Send + Sync>,
            counters: RwLock<HashMap<String, Arc<OperatorCounters>>>,
        },
    }

    impl Debug for RecorderMetricsSink {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("RecorderMetricsSink")
                .finish_non_exhaustive()
        }
    }

    fn describe_all(recorder: &dyn Recorder) {
        for &metric in ExecutionMetric::ALL {
            let unit = match metric.unit() {
                MetricUnit::Count => Unit::Count,
                MetricUnit::Bytes => Unit::Bytes,
                MetricUnit::Nanoseconds => Unit::Nanoseconds,
            };
            recorder.describe_counter(
                metric.name().into(),
                Some(unit),
                metric.description().into(),
            );
        }
    }

    fn make_labels(operator: &str, static_labels: &[Label]) -> Vec<Label> {
        let mut labels = Vec::with_capacity(static_labels.len() + 1);
        labels.push(Label::new("operator", operator.to_owned()));
        labels.extend(static_labels.iter().cloned());
        labels
    }

    fn register_all(
        recorder: &dyn Recorder,
        operator: &str,
        static_labels: &[Label],
    ) -> OperatorCounters {
        let metadata =
            Metadata::new("datafusion_tracing", Level::INFO, Some(module_path!()));
        let labels = make_labels(operator, static_labels);
        std::array::from_fn(|i| {
            let metric = ExecutionMetric::ALL[i];
            let key = Key::from_parts(metric.name(), labels.clone());
            recorder.register_counter(&key, &metadata)
        })
    }

    impl RecorderMetricsSink {
        /// Describes all execution counters on the active global (or thread-local)
        /// `metrics` recorder and returns a sink targeting it.
        pub fn global() -> Self {
            ::metrics::with_recorder(describe_all);
            Self {
                target: RecorderTarget::Global {
                    initialized: RwLock::new(HashSet::new()),
                },
                static_labels: Vec::new(),
            }
        }

        /// Describes all execution counters on `recorder` and returns a sink that
        /// caches counter handles for that recorder without consulting global state.
        pub fn new(recorder: Arc<dyn Recorder + Send + Sync>) -> Self {
            describe_all(recorder.as_ref());
            Self {
                target: RecorderTarget::Explicit {
                    recorder,
                    counters: RwLock::new(HashMap::new()),
                },
                static_labels: Vec::new(),
            }
        }

        /// Attaches static key-value labels (e.g. `workload`, `tenant`) to every emitted counter.
        ///
        /// Entries with the reserved key `"operator"` are ignored.
        pub fn with_labels<K, V>(
            mut self,
            labels: impl IntoIterator<Item = (K, V)>,
        ) -> Self
        where
            K: Into<String>,
            V: Into<String>,
        {
            self.static_labels.extend(
                labels
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .filter(|(k, _)| k != "operator")
                    .map(|(k, v)| Label::new(k, v)),
            );
            match &self.target {
                RecorderTarget::Global { initialized } => {
                    initialized.write().unwrap().clear();
                }
                RecorderTarget::Explicit { counters, .. } => {
                    counters.write().unwrap().clear();
                }
            }
            self
        }
    }

    impl MetricsSink for RecorderMetricsSink {
        fn add_counter(&self, metric: ExecutionMetric, operator: &str, delta: u64) {
            match &self.target {
                RecorderTarget::Global { initialized } => {
                    let needs_init = !initialized.read().unwrap().contains(operator)
                        && initialized.write().unwrap().insert(operator.to_owned());
                    ::metrics::with_recorder(|recorder| {
                        if needs_init {
                            for counter in
                                register_all(recorder, operator, &self.static_labels)
                            {
                                counter.increment(0);
                            }
                        }
                        let metadata = Metadata::new(
                            "datafusion_tracing",
                            Level::INFO,
                            Some(module_path!()),
                        );
                        let key = Key::from_parts(
                            metric.name(),
                            make_labels(operator, &self.static_labels),
                        );
                        recorder.register_counter(&key, &metadata).increment(delta);
                    });
                }
                RecorderTarget::Explicit { recorder, counters } => {
                    let handles = if let Some(existing) =
                        counters.read().unwrap().get(operator).cloned()
                    {
                        existing
                    } else {
                        // Register outside the cache lock so reentrant callbacks cannot deadlock.
                        let created = Arc::new(register_all(
                            recorder.as_ref(),
                            operator,
                            &self.static_labels,
                        ));
                        let (handles, inserted) = {
                            let mut cache = counters.write().unwrap();
                            if let Some(existing) = cache.get(operator) {
                                (existing.clone(), false)
                            } else {
                                cache.insert(operator.to_owned(), created.clone());
                                (created, true)
                            }
                        };
                        if inserted {
                            for counter in handles.iter() {
                                counter.increment(0);
                            }
                        }
                        handles
                    };
                    handles[metric.index()].increment(delta);
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use ::metrics::{CounterFn, Gauge, Histogram, KeyName, SharedString};
        use std::sync::{
            Mutex,
            atomic::{AtomicU64, Ordering},
        };

        #[derive(Default)]
        struct AtomicCounter {
            value: AtomicU64,
            zeros: AtomicU64,
        }

        impl CounterFn for AtomicCounter {
            fn increment(&self, value: u64) {
                if value == 0 {
                    self.zeros.fetch_add(1, Ordering::Relaxed);
                }
                self.value.fetch_add(value, Ordering::Relaxed);
            }

            fn absolute(&self, value: u64) {
                self.value.store(value, Ordering::Relaxed);
            }
        }

        #[derive(Default)]
        struct TestRecorder {
            descriptions: Mutex<HashMap<String, (Option<Unit>, String)>>,
            counters: Mutex<HashMap<Key, Arc<AtomicCounter>>>,
            on_register: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
        }

        impl Recorder for TestRecorder {
            fn describe_counter(
                &self,
                key: KeyName,
                unit: Option<Unit>,
                description: SharedString,
            ) {
                self.descriptions
                    .lock()
                    .unwrap()
                    .insert(key.as_str().to_owned(), (unit, description.to_string()));
            }

            fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

            fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
                let callback = self.on_register.lock().unwrap().take();
                if let Some(cb) = callback {
                    cb();
                }
                let handle = self
                    .counters
                    .lock()
                    .unwrap()
                    .entry(key.clone())
                    .or_default()
                    .clone();
                Counter::from_arc(handle)
            }

            fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
                Gauge::noop()
            }

            fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
                Histogram::noop()
            }
        }

        #[test]
        fn describes_counters_and_initializes_series_on_first_observation() {
            let recorder = Arc::new(TestRecorder::default());
            let sink = RecorderMetricsSink::new(recorder.clone());

            let descriptions = recorder.descriptions.lock().unwrap();
            assert_eq!(descriptions.len(), ExecutionMetric::COUNT);
            assert_eq!(
                descriptions[ExecutionMetric::ElapsedCompute.name()].0,
                Some(Unit::Nanoseconds)
            );
            drop(descriptions);

            assert!(recorder.counters.lock().unwrap().is_empty());
            sink.add_counter(ExecutionMetric::StreamsStarted, "ScanExec", 1);

            let counters = recorder.counters.lock().unwrap();
            assert_eq!(counters.len(), ExecutionMetric::COUNT);
            for &metric in ExecutionMetric::ALL {
                let key = Key::from_parts(
                    metric.name(),
                    vec![Label::new("operator", "ScanExec")],
                );
                let counter = &counters[&key];
                assert_eq!(counter.zeros.load(Ordering::Relaxed), 1);
                assert_eq!(
                    counter.value.load(Ordering::Relaxed),
                    u64::from(metric == ExecutionMetric::StreamsStarted)
                );
            }
        }

        #[test]
        fn reentrant_registration_callback_does_not_deadlock() {
            let recorder = Arc::new(TestRecorder::default());
            let sink = Arc::new(RecorderMetricsSink::new(recorder.clone()));
            let weak_sink = Arc::downgrade(&sink);
            *recorder.on_register.lock().unwrap() = Some(Arc::new(move || {
                weak_sink.upgrade().unwrap().add_counter(
                    ExecutionMetric::SpillCount,
                    "SortExec",
                    2,
                );
            }));

            sink.add_counter(ExecutionMetric::OutputRows, "SortExec", 5);
            let counters = recorder.counters.lock().unwrap();
            assert_eq!(counters.len(), ExecutionMetric::COUNT);
            let total: u64 = counters
                .values()
                .map(|c| c.value.load(Ordering::Relaxed))
                .sum();
            assert_eq!(total, 7);
        }

        #[test]
        fn global_sink_emits_to_active_local_recorder() {
            let recorder = TestRecorder::default();
            ::metrics::with_local_recorder(&recorder, || {
                let sink = RecorderMetricsSink::global();
                sink.add_counter(ExecutionMetric::OutputRows, "FilterExec", 9);
            });

            assert_eq!(
                recorder.descriptions.lock().unwrap().len(),
                ExecutionMetric::COUNT
            );
            let counters = recorder.counters.lock().unwrap();
            assert_eq!(counters.len(), ExecutionMetric::COUNT);
            let key = Key::from_parts(
                ExecutionMetric::OutputRows.name(),
                vec![Label::new("operator", "FilterExec")],
            );
            assert_eq!(counters[&key].value.load(Ordering::Relaxed), 9);
        }

        #[test]
        fn with_labels_attaches_static_labels_and_ignores_reserved_operator_key() {
            let recorder = Arc::new(TestRecorder::default());
            let sink = RecorderMetricsSink::new(recorder.clone())
                .with_labels([("workload", "interactive"), ("operator", "ignored")]);
            sink.add_counter(ExecutionMetric::ScannedBytes, "DataSourceExec", 4096);

            let counters = recorder.counters.lock().unwrap();
            let key = Key::from_parts(
                ExecutionMetric::ScannedBytes.name(),
                vec![
                    Label::new("operator", "DataSourceExec"),
                    Label::new("workload", "interactive"),
                ],
            );
            assert_eq!(counters[&key].value.load(Ordering::Relaxed), 4096);
        }
    }
}

#[cfg(feature = "opentelemetry")]
mod telemetry {
    use super::super::{ExecutionMetric, MetricUnit, MetricsSink};
    use opentelemetry::KeyValue;
    use opentelemetry::metrics::{Counter, Meter};
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    type OperatorAttributes = Arc<[KeyValue]>;

    /// [`MetricsSink`] adapter for an application-owned OpenTelemetry [`Meter`].
    ///
    /// Available with the `opentelemetry` feature. Creates synchronous `u64`
    /// counter instruments on `meter` without consulting any global provider.
    /// On first observation of an operator, all counters are initialized to zero
    /// so error and cancellation series exist before the first failure.
    #[derive(Clone, Debug)]
    pub struct OpenTelemetryMetricsSink {
        counters: Arc<[Counter<u64>; ExecutionMetric::COUNT]>,
        static_attributes: Vec<KeyValue>,
        attributes: Arc<RwLock<HashMap<String, OperatorAttributes>>>,
    }

    impl OpenTelemetryMetricsSink {
        /// Builds all execution counter instruments in `meter`.
        pub fn new(meter: Meter) -> Self {
            let counters = std::array::from_fn(|i| {
                let metric = ExecutionMetric::ALL[i];
                let unit = match metric.unit() {
                    MetricUnit::Count => "1",
                    MetricUnit::Bytes => "By",
                    MetricUnit::Nanoseconds => "ns",
                };
                meter
                    .u64_counter(metric.name())
                    .with_description(metric.description())
                    .with_unit(unit)
                    .build()
            });
            Self {
                counters: Arc::new(counters),
                static_attributes: Vec::new(),
                attributes: Arc::new(RwLock::new(HashMap::new())),
            }
        }

        /// Attaches static key-value attributes (e.g. `workload`, `tenant`) to every emitted counter.
        ///
        /// Entries with the reserved key `"operator"` are ignored.
        pub fn with_labels<K, V>(
            mut self,
            labels: impl IntoIterator<Item = (K, V)>,
        ) -> Self
        where
            K: Into<String>,
            V: Into<String>,
        {
            self.static_attributes.extend(
                labels
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .filter(|(k, _)| k != "operator")
                    .map(|(k, v)| KeyValue::new(k, v)),
            );
            self.attributes = Arc::new(RwLock::new(HashMap::new()));
            self
        }

        fn operator_attributes(&self, operator: &str) -> OperatorAttributes {
            if let Some(existing) = self.attributes.read().unwrap().get(operator).cloned()
            {
                return existing;
            }
            let (attributes, inserted) = {
                let mut cache = self.attributes.write().unwrap();
                if let Some(existing) = cache.get(operator) {
                    (existing.clone(), false)
                } else {
                    let mut attrs = Vec::with_capacity(self.static_attributes.len() + 1);
                    attrs.push(KeyValue::new("operator", operator.to_owned()));
                    attrs.extend(self.static_attributes.iter().cloned());
                    let attrs: OperatorAttributes = Arc::from(attrs);
                    cache.insert(operator.to_owned(), attrs.clone());
                    (attrs, true)
                }
            };
            if inserted {
                for counter in self.counters.iter() {
                    counter.add(0, attributes.as_ref());
                }
            }
            attributes
        }
    }

    impl MetricsSink for OpenTelemetryMetricsSink {
        fn add_counter(&self, metric: ExecutionMetric, operator: &str, delta: u64) {
            let attributes = self.operator_attributes(operator);
            self.counters[metric.index()].add(delta, attributes.as_ref());
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::error::OTelSdkResult;
        use opentelemetry_sdk::metrics::data::{
            AggregatedMetrics, MetricData, ResourceMetrics,
        };
        use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
        use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        #[derive(Debug)]
        struct ExportedPoint {
            name: String,
            unit: String,
            attributes: Vec<(String, String)>,
            value: u64,
        }

        impl ExportedPoint {
            fn attr(&self, key: &str) -> Option<&str> {
                self.attributes
                    .iter()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| v.as_str())
            }
        }

        #[derive(Clone, Debug, Default)]
        struct CapturingExporter {
            exports: Arc<Mutex<Vec<ExportedPoint>>>,
        }

        impl PushMetricExporter for CapturingExporter {
            async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
                let mut recorded = self.exports.lock().unwrap();
                for scope in metrics.scope_metrics() {
                    for metric in scope.metrics() {
                        if let AggregatedMetrics::U64(MetricData::Sum(sum)) =
                            metric.data()
                        {
                            for point in sum.data_points() {
                                let attributes = point
                                    .attributes()
                                    .map(|kv| {
                                        (
                                            kv.key.as_str().to_owned(),
                                            kv.value.as_str().into_owned(),
                                        )
                                    })
                                    .collect();
                                recorded.push(ExportedPoint {
                                    name: metric.name().to_owned(),
                                    unit: metric.unit().to_owned(),
                                    attributes,
                                    value: point.value(),
                                });
                            }
                        }
                    }
                }
                Ok(())
            }

            fn force_flush(&self) -> OTelSdkResult {
                Ok(())
            }

            fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
                Ok(())
            }

            fn temporality(&self) -> Temporality {
                Temporality::Cumulative
            }
        }

        #[test]
        fn exports_counters_with_operator_and_static_attributes() {
            let capturing = CapturingExporter::default();
            let reader = PeriodicReader::builder(capturing.clone())
                .with_interval(Duration::from_secs(3600))
                .build();
            let provider = SdkMeterProvider::builder().with_reader(reader).build();
            let sink = OpenTelemetryMetricsSink::new(provider.meter("datafusion"))
                .with_labels([("workload", "batch"), ("operator", "ignored")]);

            sink.add_counter(ExecutionMetric::OutputRows, "FilterExec", 42);
            sink.add_counter(ExecutionMetric::ElapsedCompute, "FilterExec", 1_500);
            sink.add_counter(ExecutionMetric::ScannedBytes, "DataSourceExec", 8192);
            provider.force_flush().unwrap();

            {
                let exports = capturing.exports.lock().unwrap();
                assert!(exports.iter().any(|p| {
                    p.name == ExecutionMetric::OutputRows.name()
                        && p.unit == "1"
                        && p.attr("operator") == Some("FilterExec")
                        && p.attr("workload") == Some("batch")
                        && p.value == 42
                }));
                assert!(exports.iter().any(|p| {
                    p.name == ExecutionMetric::ElapsedCompute.name()
                        && p.unit == "ns"
                        && p.attr("operator") == Some("FilterExec")
                        && p.attr("workload") == Some("batch")
                        && p.value == 1_500
                }));
                assert!(exports.iter().any(|p| {
                    p.name == ExecutionMetric::ScannedBytes.name()
                        && p.unit == "By"
                        && p.attr("operator") == Some("DataSourceExec")
                        && p.attr("workload") == Some("batch")
                        && p.value == 8192
                }));
                assert!(exports.iter().any(|p| {
                    p.name == ExecutionMetric::StreamsFailed.name()
                        && p.attr("operator") == Some("FilterExec")
                        && p.attr("workload") == Some("batch")
                        && p.value == 0
                }));
            }

            provider.shutdown().unwrap();
        }
    }
}
