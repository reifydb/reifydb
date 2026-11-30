// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::{record::MinimalSpanRecord, summary::ProfilerSummary};

pub trait ProfilerSink: Send + Sync + 'static {
	fn on_span_record(&self, _record: &MinimalSpanRecord) {}

	fn on_scope_closed(&self, summary: &ProfilerSummary);

	fn on_scope_batch(&self, summary: &ProfilerSummary);
}

pub struct NoopSink;

impl ProfilerSink for NoopSink {
	fn on_scope_closed(&self, _summary: &ProfilerSummary) {}

	fn on_scope_batch(&self, _summary: &ProfilerSummary) {}
}

pub fn noop_sink() -> Arc<dyn ProfilerSink> {
	Arc::new(NoopSink)
}

#[cfg(test)]
mod tests;
