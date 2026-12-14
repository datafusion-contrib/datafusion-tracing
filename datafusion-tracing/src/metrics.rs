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

use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;
use tracing::{Span, field};

/// Records execution metrics and logs them via tracing upon completion.
///
/// This struct is owned by an execution recorder group so metrics are aggregated
/// and recorded once all executed partition streams have completed.
pub(crate) struct MetricsRecorder {
    /// Execution plan to retrieve metrics from once stream execution is finished.
    execution_plan: Arc<dyn ExecutionPlan>,
}

impl MetricsRecorder {
    pub fn new(execution_plan: Arc<dyn ExecutionPlan>) -> Self {
        Self { execution_plan }
    }

    /// Aggregates and logs the collected metrics onto `span`.
    pub fn record(&self, span: &Span) {
        let Some(metrics) = self.execution_plan.metrics() else {
            return;
        };
        for metric in metrics.aggregate_by_name().iter() {
            span.record(
                format!("datafusion.metrics.{}", metric.value().name()).as_str(),
                field::display(metric.value()),
            );
        }
    }
}
