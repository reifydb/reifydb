// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use reifydb_model::{
	execution::{ErrorOrigin, ExecutionResult},
	metrics::execution::ExecutionMetrics,
	retry::attempts::Attempts,
};
use reifydb_runtime::context::rng::Rng;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::duration::Duration,
};

use super::{Backoff, RetryStrategy, compute_backoff, exponential_cap};

fn ok() -> ExecutionResult {
	ExecutionResult {
		result_sets: vec![],
		named_system_columns: vec![],
		error: None,
		origin: None,
		metrics: ExecutionMetrics::default(),
	}
}

fn err(code: &str) -> ExecutionResult {
	ExecutionResult {
		result_sets: vec![],
		named_system_columns: vec![],
		error: Some(ValueError(Box::new(Diagnostic {
			code: code.to_string(),
			rql: None,
			message: format!("{} test", code),
			column: None,
			fragment: Fragment::None,
			label: None,
			help: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}))),
		origin: Some(ErrorOrigin::Statement),
		metrics: ExecutionMetrics::default(),
	}
}

fn no_sleep_strategy(attempts_max: u32) -> RetryStrategy {
	RetryStrategy {
		attempts_max: Attempts::new(attempts_max),
		backoff: Backoff::ExponentialJitter {
			base: Duration::zero(),
			max: Duration::zero(),
		},
	}
}

#[test]
fn success_first_try_runs_closure_once() {
	let strategy = no_sleep_strategy(5);
	let rng = Rng::default();
	let calls = Cell::new(0u32);
	let result = strategy.execute(&rng, "", || {
		calls.set(calls.get() + 1);
		ok()
	});
	assert!(result.is_ok());
	assert_eq!(calls.get(), 1);
}

#[test]
fn non_conflict_error_is_not_retried() {
	let strategy = no_sleep_strategy(5);
	let rng = Rng::default();
	let calls = Cell::new(0u32);
	let result = strategy.execute(&rng, "", || {
		calls.set(calls.get() + 1);
		err("TXN_002")
	});
	assert!(result.is_err());
	assert_eq!(calls.get(), 1);
}

#[test]
fn conflict_retries_then_succeeds() {
	let strategy = no_sleep_strategy(5);
	let rng = Rng::default();
	let calls = Cell::new(0u32);
	let result = strategy.execute(&rng, "", || {
		let n = calls.get();
		calls.set(n + 1);
		if n < 2 {
			err("TXN_001")
		} else {
			ok()
		}
	});
	assert!(result.is_ok());
	assert_eq!(calls.get(), 3);
}

#[test]
fn conflict_exhausts_attempts_returns_last_error() {
	let strategy = no_sleep_strategy(4);
	let rng = Rng::default();
	let calls = Cell::new(0u32);
	let result = strategy.execute(&rng, "", || {
		calls.set(calls.get() + 1);
		err("TXN_001")
	});
	assert!(result.is_err());
	assert_eq!(result.error.as_ref().unwrap().code, "TXN_001");
	assert_eq!(calls.get(), 4);
}

#[test]
fn jittered_backoff_stays_within_cap() {
	let base = Duration::from_milliseconds(10).unwrap();
	let max = Duration::from_milliseconds(100).unwrap();
	let backoff = Backoff::ExponentialJitter {
		base,
		max,
	};
	let rng = Rng::default();
	for attempt in 0..8 {
		let cap = exponential_cap(base, max, attempt);
		for _ in 0..50 {
			let d = compute_backoff(&backoff, attempt, &rng);
			assert!(d <= cap, "attempt {}: {:?} exceeds cap {:?}", attempt, d, cap);
		}
	}
}

#[test]
fn seeded_rng_produces_deterministic_jitter() {
	let base = Duration::from_milliseconds(5).unwrap();
	let max = Duration::from_milliseconds(200).unwrap();
	let backoff = Backoff::ExponentialJitter {
		base,
		max,
	};
	let sample = |seed: u64| -> Vec<Duration> {
		let rng = Rng::seeded(seed);
		(0..8).map(|attempt| compute_backoff(&backoff, attempt, &rng)).collect()
	};
	assert_eq!(sample(42), sample(42));
	assert_ne!(sample(42), sample(43));
}

#[test]
fn seeded_rng_produces_exact_pinned_jitter_values() {
	let base = Duration::from_milliseconds(5).unwrap();
	let max = Duration::from_milliseconds(200).unwrap();
	let backoff = Backoff::ExponentialJitter {
		base,
		max,
	};
	let nanos = |seed: u64| -> Vec<u64> {
		let rng = Rng::seeded(seed);
		(0..8).map(|attempt| compute_backoff(&backoff, attempt, &rng).as_nanos().unwrap() as u64).collect()
	};

	let expected_42: Vec<u64> =
		vec![3_848_394, 113_809, 2_934_288, 23_292_485, 77_680_508, 31_066_617, 36_519_179, 190_866_841];
	let expected_43: Vec<u64> =
		vec![3_974_671, 4_842_103, 12_057_439, 29_830_325, 72_334_216, 22_229_100, 36_417_439, 81_417_246];

	assert_eq!(nanos(42), expected_42);
	assert_eq!(nanos(43), expected_43);

	assert_eq!(nanos(42), expected_42);
	assert_eq!(nanos(43), expected_43);
}

#[test]
fn exponential_cap_saturates_at_max() {
	let base = Duration::from_milliseconds(5).unwrap();
	let max = Duration::from_milliseconds(200).unwrap();
	assert_eq!(exponential_cap(base, max, 0), Duration::from_milliseconds(5).unwrap());
	assert_eq!(exponential_cap(base, max, 1), Duration::from_milliseconds(10).unwrap());
	assert_eq!(exponential_cap(base, max, 5), Duration::from_milliseconds(160).unwrap());
	assert_eq!(exponential_cap(base, max, 6), max);
	assert_eq!(exponential_cap(base, max, 100), max);
}

#[test]
fn the_default_uses_jittered_backoff() {
	let s = RetryStrategy::default();
	assert_eq!(s.attempts_max, Attempts::new(20));
	let Backoff::ExponentialJitter {
		base,
		max,
	} = s.backoff;
	assert_eq!(base, Duration::from_milliseconds(5).unwrap());
	assert_eq!(max, Duration::from_milliseconds(200).unwrap());
}

#[test]
fn backoff_for_draws_the_same_jitter_as_the_sync_retry_loop() {
	// The async path must back off exactly like the sync path, otherwise the two would contend differently.
	let strategy = RetryStrategy::default();
	let split = Rng::seeded(42);
	let old = Rng::seeded(42);
	for attempt in 0..25 {
		assert_eq!(strategy.backoff_for(attempt, &split), compute_backoff(&strategy.backoff, attempt, &old));
	}
	let nanos: Vec<u64> = {
		let rng = Rng::seeded(42);
		(0..8).map(|attempt| strategy.backoff_for(attempt, &rng).as_nanos().unwrap() as u64).collect()
	};
	assert_eq!(
		nanos,
		vec![3_848_394, 113_809, 2_934_288, 23_292_485, 77_680_508, 31_066_617, 36_519_179, 190_866_841]
	);
}

#[test]
fn after_conflict_grants_a_backoff_for_every_attempt_but_the_last() {
	// One extra or one missing retry would change how often a conflicting command runs.
	let strategy = RetryStrategy::default();
	let rng = Rng::seeded(7);
	let expected = Rng::seeded(7);
	for attempt in 0..19 {
		let delay = strategy.after_conflict(attempt, &rng, "");
		assert_eq!(delay, Some(strategy.backoff_for(attempt, &expected)), "attempt {attempt}");
	}
	assert_eq!(strategy.after_conflict(19, &rng, ""), None);
}

#[test]
fn only_a_transaction_conflict_is_retryable() {
	// Retrying a non-conflict error would re-run a command that can never succeed.
	let strategy = RetryStrategy::default();
	assert!(strategy.is_retryable(err("TXN_001").error.as_ref().unwrap()));
	assert!(!strategy.is_retryable(err("TXN_002").error.as_ref().unwrap()));
	assert!(!strategy.is_retryable(err("CA_002").error.as_ref().unwrap()));
}
