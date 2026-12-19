// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{keyspace::operator_queue::OPERATOR_QUEUES, state::KeyspaceId},
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_value::byte_size::ByteSize;

use crate::store::StandardOperatorStore;

const SCOPE: &str = "operator_queue";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OperatorQueueMetrics {
	pub operator: OperatorId,
	pub queue: KeyspaceId,
	pub entries: usize,
	pub bytes: usize,
}

pub(crate) struct OperatorQueueCollector(pub(crate) StandardOperatorStore);

impl MetricsCollector for OperatorQueueCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let metrics = self.0.resident.operator_queues().metrics();
		for spec in OPERATOR_QUEUES.iter() {
			let (entries, bytes) = metrics
				.iter()
				.filter(|metric| metric.queue == spec.id)
				.fold((0, 0), |(entries, bytes), metric| {
					(entries + metric.entries, bytes + metric.bytes)
				});
			let scope = format!("{SCOPE}::{}", short_name(spec.name));
			out.push(MetricsSample::count(scope.clone(), "entries", entries as u64));
			out.push(MetricsSample::bytes(scope, "bytes", ByteSize::from_bytes(bytes as u64)));
		}
		for metric in metrics {
			let scope = format!(
				"{SCOPE}::operator::{}::{}",
				metric.operator.0,
				short_name(&metric.queue.name())
			);
			out.push(MetricsSample::count(scope.clone(), "entries", metric.entries as u64));
			out.push(MetricsSample::bytes(scope, "bytes", ByteSize::from_bytes(metric.bytes as u64)));
		}
	}
}

fn short_name(name: &str) -> &str {
	name.strip_prefix("OPERATOR_QUEUE_")
		.unwrap_or_else(|| panic!("operator queue {name} does not carry the OPERATOR_QUEUE_ prefix"))
}
