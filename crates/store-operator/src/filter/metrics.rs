// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::metrics::{
	collect::MetricsCollector,
	sample::{MetricsSample, Reading},
};

use crate::store::buffered_disk::BufferedDiskOperatorStore;

const SCOPE: &str = "operator_filter";

pub(crate) struct KeyFilterCollector(pub(crate) BufferedDiskOperatorStore);

impl MetricsCollector for KeyFilterCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let metrics = self.0.flush.filters().metrics();
		out.push(MetricsSample::count(SCOPE, "operators", metrics.operators));
		out.push(MetricsSample::count(SCOPE, "not_ready_operators", metrics.not_ready_operators));
		out.push(MetricsSample::bytes(SCOPE, "bytes", metrics.bytes));
		out.push(MetricsSample::counter(SCOPE, "absent_keys", metrics.absent_keys));
		out.push(MetricsSample::counter(SCOPE, "maybe_keys", metrics.maybe_keys));
		out.push(MetricsSample::counter(SCOPE, "false_positive_keys", metrics.false_positive_keys));
		out.push(MetricsSample::counter(SCOPE, "not_ready_keys", metrics.not_ready_keys));
		out.push(MetricsSample::counter(SCOPE, "builds", metrics.builds));
		out.push(MetricsSample::counter(SCOPE, "build_keys", metrics.build_keys));
		out.push(MetricsSample::cumulative(SCOPE, "build_time", Reading::Duration(metrics.build_time)));
		out.push(MetricsSample::cumulative(SCOPE, "not_ready_time", Reading::Duration(metrics.not_ready_time)));
	}
}
