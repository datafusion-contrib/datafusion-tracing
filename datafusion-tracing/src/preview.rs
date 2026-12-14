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

use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::Result as DataFusionResult;
use std::sync::{Arc, OnceLock};
use tracing::Span;

pub type PreviewFn = dyn Fn(&RecordBatch) -> Result<String, ArrowError> + Send + Sync;

/// Stores up to the first `limit` rows per partition for preview.
pub(crate) struct PreviewRecorder {
    limit: usize,
    partition_previews: Vec<OnceLock<RecordBatch>>,
    preview_fn: Arc<PreviewFn>,
}

impl PreviewRecorder {
    /// Returns a new builder for creating a `PreviewRecorder`.
    pub fn builder(partition_count: usize) -> PreviewRecorderBuilder {
        PreviewRecorderBuilder {
            partition_count,
            limit: None,
            preview_fn: Arc::new(default_preview_fn),
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn store_partition_preview(&self, partition: usize, preview_batch: RecordBatch) {
        self.partition_previews[partition]
            .set(preview_batch)
            .unwrap_or_else(|e| {
                tracing::warn!(
                    "Failed to set preview batch for partition {}: {:?}",
                    partition,
                    e
                )
            });
    }

    /// Concatenates partition previews, formats up to `limit` rows, and records `datafusion.preview`.
    pub fn record(&self, span: &Span) {
        // Collect each partition's preview batch.
        let preview_batches: Vec<_> = self
            .partition_previews
            .iter()
            .filter_map(|cell| cell.get())
            .collect();

        // Concatenate all preview batches.
        if preview_batches.is_empty() {
            return;
        }
        let preview_schema = preview_batches[0].schema();
        if let Ok(concat) = concat_batches(&preview_schema, preview_batches) {
            let num_rows = concat.num_rows().min(self.limit);
            let sliced = concat.slice(0, num_rows);

            // Format and record the preview.
            match self.preview_fn.as_ref()(&sliced) {
                Ok(preview_str) => {
                    // Record the preview string in the span.
                    span.record("datafusion.preview", preview_str.to_string());
                }
                Err(e) => {
                    // Warn that formatting failed
                    tracing::warn!("Failed to format preview: {}", e);
                }
            }
        }
    }
}

/// Per-partition preview buffer updated inline by `InstrumentedRecordBatchStream`.
pub(crate) struct PartitionPreview {
    partition: usize,
    stored_rows: usize,
    limit: usize,
    preview_batch: Option<RecordBatch>,
}

impl PartitionPreview {
    pub fn new(partition: usize, limit: usize) -> Self {
        Self {
            partition,
            stored_rows: 0,
            limit,
            preview_batch: None,
        }
    }

    pub fn record_batch(&mut self, batch: &RecordBatch) -> DataFusionResult<()> {
        // If there's capacity left in the preview, store up to `limit` rows.
        if self.stored_rows < self.limit {
            let needed = self.limit - self.stored_rows;
            let to_store = needed.min(batch.num_rows());

            if to_store > 0 {
                let batch_slice = batch.slice(0, to_store);
                if let Some(preview_batch) = &self.preview_batch {
                    self.preview_batch.replace(concat_batches(
                        &preview_batch.schema(),
                        [preview_batch, &batch_slice],
                    )?);
                } else {
                    self.preview_batch.replace(batch_slice);
                }
                self.stored_rows += to_store;
            }
        }
        Ok(())
    }

    pub fn finish(&mut self, recorder: &PreviewRecorder) {
        if let Some(preview_batch) = self.preview_batch.take() {
            recorder.store_partition_preview(self.partition, preview_batch);
        }
    }
}

fn default_preview_fn(batch: &RecordBatch) -> Result<String, ArrowError> {
    pretty_format_batches(std::slice::from_ref(batch)).map(|b| b.to_string())
}

/// Builder for [`PreviewRecorder`].
pub(crate) struct PreviewRecorderBuilder {
    partition_count: usize,
    limit: Option<usize>,
    preview_fn: Arc<PreviewFn>,
}

impl PreviewRecorderBuilder {
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn preview_fn(mut self, preview_fn: Option<Arc<PreviewFn>>) -> Self {
        if let Some(preview_fn) = preview_fn {
            self.preview_fn = preview_fn;
        } else {
            self.preview_fn = Arc::new(default_preview_fn);
        }
        self
    }

    /// Build the `PreviewRecorder`.
    pub fn build(self) -> PreviewRecorder {
        PreviewRecorder {
            limit: self.limit.unwrap_or_default(),
            partition_previews: (0..self.partition_count)
                .map(|_| OnceLock::new())
                .collect(),
            preview_fn: Arc::clone(&self.preview_fn),
        }
    }
}
