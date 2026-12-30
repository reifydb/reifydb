// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::metrics::{collect::MetricsCollector, sample::MetricsSample};
use reifydb_store_api::operator::api::Checkpoints;

use crate::{operator_queue::metrics::OperatorQueueCollector, store::OperatorStoreImpl};

pub(crate) fn of(store: OperatorStoreImpl) -> Vec<Arc<dyn MetricsCollector>> {
	vec![Arc::new(CheckpointCollector(store.clone())), Arc::new(OperatorQueueCollector(store))]
}

struct CheckpointCollector(OperatorStoreImpl);

impl MetricsCollector for CheckpointCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let flows = self
			.0
			.checkpoint_list()
			.unwrap_or_else(|err| panic!("flow checkpoints could not be listed for metrics: {err}"));
		let oldest = flows
			.iter()
			.filter_map(|flow| {
				let checkpoint = self.0.checkpoint_get(*flow).unwrap_or_else(|err| {
					panic!("flow {} checkpoint could not be read for metrics: {err}", flow.0)
				});
				checkpoint.map(|checkpoint| (*flow, checkpoint))
			})
			.min_by_key(|(_, checkpoint)| checkpoint.lsn);
		out.push(MetricsSample::count("operator_checkpoints", "flows", flows.len() as u64));
		if let Some((flow, checkpoint)) = oldest {
			out.push(MetricsSample::count("operator_checkpoints", "oldest_flow", flow.0));
			out.push(MetricsSample::count("operator_checkpoints", "oldest_lsn", checkpoint.lsn.as_u64()));
			out.push(MetricsSample::version(
				"operator_checkpoints",
				"oldest_version",
				checkpoint.version.0,
			));
		}
	}
}
