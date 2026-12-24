// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::fingerprint::StatementFingerprint;
use reifydb_sub_metrics::accumulator::StatementMetricsAccumulator;
use reifydb_value::{util::hash::Hash128, value::duration::Duration};

mod os_threads;

fn fp(n: u128) -> StatementFingerprint {
	StatementFingerprint(Hash128(n))
}

fn micros(n: u64) -> Duration {
	Duration::from_micros_infallible(n)
}

#[test]
fn first_record_creates_entry() {
	let acc = StatementMetricsAccumulator::new();
	acc.record(fp(1), "From test::users", micros(100), micros(50), 10, true);
	let snap = acc.snapshot();
	assert_eq!(snap.len(), 1);
	let (key, stats) = &snap[0];
	assert_eq!(*key, fp(1));
	assert_eq!(stats.normalized_rql(), "From test::users");
	assert_eq!(stats.calls(), 1);
}

#[test]
fn subsequent_records_reuse_entry() {
	let acc = StatementMetricsAccumulator::new();
	acc.record(fp(1), "q", micros(100), Duration::zero(), 0, true);
	acc.record(fp(1), "q", micros(200), Duration::zero(), 0, true);
	acc.record(fp(1), "q", micros(50), Duration::zero(), 0, true);
	let snap = acc.snapshot();
	assert_eq!(snap.len(), 1);
	assert_eq!(snap[0].1.calls(), 3);
	assert_eq!(snap[0].1.total_duration(), micros(350));
}

#[test]
fn distinct_fingerprints_create_separate_entries() {
	let acc = StatementMetricsAccumulator::new();
	acc.record(fp(1), "q1", micros(100), Duration::zero(), 0, true);
	acc.record(fp(2), "q2", micros(200), Duration::zero(), 0, true);
	acc.record(fp(3), "q3", micros(300), Duration::zero(), 0, true);
	let snap = acc.snapshot();
	assert_eq!(snap.len(), 3);
}
