// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{derive_seed, resolve_seed, workload_base};

#[test]
fn same_index_seeds_differ_across_workloads() {
	let base = 7;
	assert_ne!(
		resolve_seed(None, workload_base(base, "aggregate_count_chaos"), 5),
		resolve_seed(None, workload_base(base, "distinct_chaos"), 5)
	);
}

#[test]
fn a_workload_base_is_stable_for_replay() {
	assert_eq!(workload_base(7, "aggregate_count_chaos"), workload_base(7, "aggregate_count_chaos"));
	assert_ne!(workload_base(7, "aggregate_count_chaos"), workload_base(8, "aggregate_count_chaos"));
}

#[test]
fn a_pinned_seed_still_overrides_the_workload_name() {
	assert_eq!(resolve_seed(Some(42), workload_base(7, "aggregate_count_chaos"), 5), 42);
	assert_eq!(resolve_seed(Some(42), workload_base(9, "distinct_chaos"), 3), 42);
}

#[test]
fn derive_seed_is_deterministic_and_decorrelated() {
	assert_eq!(derive_seed(1, 1), derive_seed(1, 1));
	assert_ne!(derive_seed(1, 1), derive_seed(1, 2));
	assert_ne!(derive_seed(1, 1), derive_seed(2, 1));
}

#[test]
fn derived_iteration_seeds_are_distinct() {
	let mut seeds: Vec<u64> = (0..1000u64).map(|i| derive_seed(42, i)).collect();
	let total = seeds.len();
	seeds.sort_unstable();
	seeds.dedup();
	assert_eq!(seeds.len(), total, "iteration seeds collide");
}

#[test]
fn pinned_seed_reproduces_exactly() {
	assert_eq!(resolve_seed(Some(42), 7, 3), 42);
	assert_eq!(resolve_seed(Some(42), 0, 0), 42);
	assert_eq!(resolve_seed(Some(42), 999, 31), 42);
}

#[test]
fn unpinned_seed_is_per_index_and_per_base() {
	assert_eq!(resolve_seed(None, 7, 3), derive_seed(7, 3));
	assert_ne!(resolve_seed(None, 7, 3), resolve_seed(None, 7, 4));
	assert_ne!(resolve_seed(None, 7, 3), resolve_seed(None, 8, 3));
}
