// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::metrics::{
	collect::MetricsCollector,
	sample::{MetricsSample, Reading},
};

use crate::store::buffered_disk::BufferedDiskOperatorStore;

const SCOPE: &str = "operator_point_cache";

pub(crate) struct PointCacheCollector(pub(crate) BufferedDiskOperatorStore);

impl MetricsCollector for PointCacheCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let metrics = self.0.flush.point_cache().metrics();
		out.push(MetricsSample::bytes(SCOPE, "budget", metrics.budget));
		out.push(MetricsSample::bytes(SCOPE, "resident", metrics.resident));
		out.push(MetricsSample::bytes(SCOPE, "payload", metrics.payload));
		out.push(MetricsSample::count(SCOPE, "entries", metrics.entries));
		out.push(MetricsSample::counter(SCOPE, "hits", metrics.hits));
		out.push(MetricsSample::counter(SCOPE, "misses", metrics.misses));
		out.push(MetricsSample::counter(SCOPE, "puts", metrics.puts));
		out.push(MetricsSample::counter(SCOPE, "removes", metrics.removes));
		out.push(MetricsSample::counter(SCOPE, "evictions", metrics.evictions));
		out.push(MetricsSample::counter(SCOPE, "refused", metrics.refused));
		out.push(MetricsSample::counter(SCOPE, "retain_passes", metrics.retain_passes));
		out.push(MetricsSample::counter(SCOPE, "retain_entries", metrics.retain_entries));
		out.push(MetricsSample::cumulative(SCOPE, "retain_time", Reading::Duration(metrics.retain_time)));
	}
}
