// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_value::value::duration::Duration;

pub struct StatementMetricsAggregate {
	normalized_rql: String,
	calls: AtomicU64,
	total_duration: AtomicU64,
	max_duration: AtomicU64,
	total_compute: AtomicU64,
	total_rows: AtomicU64,
	errors: AtomicU64,
}

impl StatementMetricsAggregate {
	pub fn new(normalized_rql: String) -> Self {
		Self {
			normalized_rql,
			calls: AtomicU64::new(0),
			total_duration: AtomicU64::new(0),
			max_duration: AtomicU64::new(0),
			total_compute: AtomicU64::new(0),
			total_rows: AtomicU64::new(0),
			errors: AtomicU64::new(0),
		}
	}

	pub fn record(&self, duration: Duration, compute: Duration, rows: u64, success: bool) {
		let duration_micros = duration.microseconds().unwrap_or(0) as u64;
		let compute_micros = compute.microseconds().unwrap_or(0) as u64;

		self.calls.fetch_add(1, Ordering::Relaxed);
		self.total_duration.fetch_add(duration_micros, Ordering::Relaxed);
		self.total_compute.fetch_add(compute_micros, Ordering::Relaxed);
		self.total_rows.fetch_add(rows, Ordering::Relaxed);

		if !success {
			self.errors.fetch_add(1, Ordering::Relaxed);
		}

		let mut current = self.max_duration.load(Ordering::Relaxed);
		while duration_micros > current {
			match self.max_duration.compare_exchange_weak(
				current,
				duration_micros,
				Ordering::Relaxed,
				Ordering::Relaxed,
			) {
				Ok(_) => break,
				Err(actual) => current = actual,
			}
		}
	}

	pub fn normalized_rql(&self) -> &str {
		&self.normalized_rql
	}

	pub fn calls(&self) -> u64 {
		self.calls.load(Ordering::Relaxed)
	}

	pub fn total_duration(&self) -> Duration {
		Duration::from_micros_infallible(self.total_duration.load(Ordering::Relaxed))
	}

	pub fn max_duration(&self) -> Duration {
		Duration::from_micros_infallible(self.max_duration.load(Ordering::Relaxed))
	}

	pub fn total_compute(&self) -> Duration {
		Duration::from_micros_infallible(self.total_compute.load(Ordering::Relaxed))
	}

	pub fn total_rows(&self) -> u64 {
		self.total_rows.load(Ordering::Relaxed)
	}

	pub fn errors(&self) -> u64 {
		self.errors.load(Ordering::Relaxed)
	}

	#[must_use]
	pub fn mean_duration(&self) -> Duration {
		let calls = self.calls();
		self.total_duration
			.load(Ordering::Relaxed)
			.checked_div(calls)
			.map_or(Duration::zero(), Duration::from_micros_infallible)
	}
}

#[cfg(test)]
mod tests;
