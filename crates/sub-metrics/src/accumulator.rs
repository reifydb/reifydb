// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use dashmap::DashMap;
use reifydb_model::{fingerprint::StatementFingerprint, metrics::execution::cut_normalized_rql};
use reifydb_value::value::duration::Duration;

use crate::statement::StatementMetricsAggregate;

pub struct StatementMetricsAccumulator {
	map: DashMap<StatementFingerprint, Arc<StatementMetricsAggregate>>,
}

impl Default for StatementMetricsAccumulator {
	fn default() -> Self {
		Self::new()
	}
}

impl StatementMetricsAccumulator {
	pub fn new() -> Self {
		Self {
			map: DashMap::new(),
		}
	}

	pub fn record(
		&self,
		fingerprint: StatementFingerprint,
		normalized_rql: &str,
		duration: Duration,
		compute: Duration,
		rows: u64,
		success: bool,
	) {
		if let Some(stats) = self.map.get(&fingerprint) {
			stats.record(duration, compute, rows, success);
			return;
		}

		let stats =
			self.map.entry(fingerprint)
				.or_insert_with(|| {
					let text = cut_normalized_rql(normalized_rql).to_owned();
					Arc::new(StatementMetricsAggregate::new(text))
				})
				.clone();

		stats.record(duration, compute, rows, success);
	}

	#[must_use]
	pub fn snapshot(&self) -> Vec<(StatementFingerprint, Arc<StatementMetricsAggregate>)> {
		self.map.iter().map(|entry| (*entry.key(), entry.value().clone())).collect()
	}
}
