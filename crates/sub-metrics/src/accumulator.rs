// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use dashmap::DashMap;
use reifydb_catalog_api::catalog::metric::STATEMENT_STATS_CAPACITY;
use reifydb_model::{fingerprint::StatementFingerprint, metrics::execution::cut_normalized_rql};
use reifydb_value::value::duration::Duration;

use crate::statement::StatementMetricsAggregate;

const STATEMENTS_MAX: usize = STATEMENT_STATS_CAPACITY as usize;
const STATEMENTS_DROPPED_AT_ONCE: usize = STATEMENTS_MAX / 10;

struct Tracked {
	aggregate: Arc<StatementMetricsAggregate>,
	last_used: AtomicU64,
}

pub struct StatementMetricsAccumulator {
	map: DashMap<StatementFingerprint, Tracked>,
	uses: AtomicU64,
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
			uses: AtomicU64::new(0),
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
		let used = self.uses.fetch_add(1, Ordering::Relaxed);
		if let Some(tracked) = self.map.get(&fingerprint) {
			tracked.last_used.store(used, Ordering::Relaxed);
			tracked.aggregate.record(duration, compute, rows, success);
			return;
		}

		self.map.entry(fingerprint)
			.or_insert_with(|| {
				let text = cut_normalized_rql(normalized_rql).to_owned();
				Tracked {
					aggregate: Arc::new(StatementMetricsAggregate::new(text)),
					last_used: AtomicU64::new(used),
				}
			})
			.aggregate
			.record(duration, compute, rows, success);

		if self.map.len() > STATEMENTS_MAX {
			self.drop_least_recently_used();
		}
	}

	fn drop_least_recently_used(&self) {
		let mut by_use: Vec<(u64, StatementFingerprint)> =
			self.map.iter()
				.map(|entry| (entry.value().last_used.load(Ordering::Relaxed), *entry.key()))
				.collect();
		by_use.sort_unstable_by_key(|(used, _)| *used);
		for (_, fingerprint) in by_use.into_iter().take(STATEMENTS_DROPPED_AT_ONCE) {
			self.map.remove(&fingerprint);
		}
	}

	#[must_use]
	pub fn snapshot(&self) -> Vec<(StatementFingerprint, Arc<StatementMetricsAggregate>)> {
		self.map.iter().map(|entry| (*entry.key(), entry.value().aggregate.clone())).collect()
	}
}
