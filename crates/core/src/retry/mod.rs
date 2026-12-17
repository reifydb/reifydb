// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod attempts;

#[cfg(not(reifydb_target = "wasm"))]
use std::thread;

use attempts::Attempts;
use reifydb_runtime::context::rng::{Rng, rng_bound::RngBound};
use reifydb_value::{error::ValueError, value::duration::Duration};
use tracing::{debug, warn};

use crate::execution::ExecutionResult;

pub enum Backoff {
	ExponentialJitter {
		base: Duration,
		max: Duration,
	},
}

pub struct RetryStrategy {
	pub attempts_max: Attempts,
	pub backoff: Backoff,
}

impl Default for RetryStrategy {
	fn default() -> Self {
		Self {
			attempts_max: Attempts::new(20),
			backoff: Backoff::ExponentialJitter {
				base: Duration::from_milliseconds(5).unwrap(),
				max: Duration::from_milliseconds(200).unwrap(),
			},
		}
	}
}

impl RetryStrategy {
	pub fn execute<F>(&self, rng: &Rng, rql: &str, f: F) -> ExecutionResult
	where
		F: FnMut() -> ExecutionResult,
	{
		self.run(rng, rql, f, |result| result.error.as_ref().is_some_and(is_conflict))
	}

	pub fn retry<T, F>(&self, rng: &Rng, operation: &str, f: F) -> Result<T, ValueError>
	where
		F: FnMut() -> Result<T, ValueError>,
	{
		self.run(rng, operation, f, |result| result.as_ref().is_err_and(is_conflict))
	}

	pub fn is_retryable(&self, err: &ValueError) -> bool {
		is_conflict(err)
	}

	pub fn backoff_for(&self, attempt: u32, rng: &Rng) -> Duration {
		compute_backoff(&self.backoff, attempt, rng)
	}

	pub fn after_conflict(&self, attempt: u32, rng: &Rng, rql: &str) -> Option<Duration> {
		if attempt + 1 >= self.attempts_max.attempts() {
			warn!(
				attempt = attempt + 1,
				max_attempts = self.attempts_max.attempts(),
				rql = %rql,
				"Transaction conflict retries exhausted"
			);
			return None;
		}
		let delay = self.backoff_for(attempt, rng);
		debug!(
			attempt = attempt + 1,
			max_attempts = self.attempts_max.attempts(),
			delay_us = delay.microseconds().unwrap_or(0) as u64,
			rql = %rql,
			"Transaction conflict detected, retrying after backoff"
		);
		Some(delay)
	}

	fn run<R>(&self, rng: &Rng, rql: &str, mut f: impl FnMut() -> R, conflicted: impl Fn(&R) -> bool) -> R {
		let mut last_result = None;
		for attempt in 0..self.attempts_max.attempts() {
			let result = f();
			if !conflicted(&result) {
				return result;
			}
			last_result = Some(result);
			if let Some(delay) = self.after_conflict(attempt, rng, rql)
				&& !delay.is_zero()
			{
				pause(delay);
			}
		}
		last_result.unwrap()
	}
}

#[cfg(not(reifydb_target = "wasm"))]
fn pause(delay: Duration) {
	thread::sleep(delay.to_std());
}

#[cfg(reifydb_target = "wasm")]
fn pause(_delay: Duration) {}

pub fn is_conflict(err: &ValueError) -> bool {
	err.code == "TXN_001"
}

fn compute_backoff(backoff: &Backoff, attempt: u32, rng: &Rng) -> Duration {
	match backoff {
		Backoff::ExponentialJitter {
			base,
			max,
		} => {
			let cap = exponential_cap(*base, *max, attempt);
			let cap_nanos = cap.as_nanos().unwrap_or(0).max(0) as u64;
			if cap_nanos == 0 {
				return Duration::zero();
			}
			let sampled = rng.infra_u64_inclusive(RngBound::new(cap_nanos));
			Duration::from_nanoseconds(sampled as i64).unwrap()
		}
	}
}

fn exponential_cap(base: Duration, max: Duration, attempt: u32) -> Duration {
	let shift = attempt.min(30);
	let multiplier = 1i64 << shift;
	base.saturating_mul(multiplier).min(max)
}

#[cfg(test)]
mod tests;
