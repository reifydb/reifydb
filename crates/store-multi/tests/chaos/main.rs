// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "chaos")]

//! Model-based chaos for store-multi: a seeded op sequence runs against a full-history oracle and three
//! store configurations, and every read is differentially checked. Flush collapses MVCC history below its
//! cutoff, so the oracle is only queried at versions >= the high flush floor W (the max flush cutoff so far).

extern crate reifydb_testing_core as reifydb_testing;

mod concurrency;
mod fixtures;
mod lifecycle;
mod multiobject;
mod oracle;
mod snapshot;
mod workload;

use reifydb_model::interface::catalog::{id::object::TableId, storage::StorageId};
use reifydb_testing_core::chaos_test;

use crate::workload::{Params, drive};

pub const STORAGE: StorageId = StorageId::Table(TableId::persistent(1));

chaos_test!(multi_store_chaos, |seed| {
	// The keyspace is wide enough to span many cache pages, so reads exercise warming and eviction.
	drive(
		seed,
		Params {
			keyspace: 96,
			steps_min: 60,
			steps_max: 160,
			commit_pct: 45,
			flush_pct: 20,
			remove_pct: 25,
			deltas_max: 6,
			batch_max: 40,
		},
	);
});

chaos_test!(multi_store_flush_heavy_chaos, |seed| {
	// Frequent partial flushes over a small keyspace leave a sparse commit buffer over a dense
	// persistent tier across batch boundaries, which is where the cold-merge horizon bites.
	drive(
		seed,
		Params {
			keyspace: 64,
			steps_min: 80,
			steps_max: 200,
			commit_pct: 40,
			flush_pct: 40,
			remove_pct: 30,
			deltas_max: 5,
			batch_max: 24,
		},
	);
});

chaos_test!(multi_store_lifecycle_chaos, |seed| {
	// Tombstones, flushes and historical GC interleaved must leave no ghost, no premature loss, and agreeing
	// configs.
	lifecycle::drive(
		seed,
		lifecycle::Params {
			keyspace: 600,
			steps_min: 120,
			steps_max: 240,
			commit_pct: 40,
			flush_pct: 16,
			histgc_pct: 8,
			remove_pct: 22,
			deltas_max: 14,
			batch_max: 32,
		},
	);
});

chaos_test!(multi_object_isolation_chaos, |seed| {
	// Commits and flushes across several objects must never bleed rows from one object into another.
	multiobject::drive(
		seed,
		multiobject::Params {
			keyspace: 240,
			steps_min: 120,
			steps_max: 240,
			commit_pct: 40,
			flush_pct: 16,
			remove_pct: 22,
			deltas_max: 12,
			batch_max: 32,
		},
	);
});

chaos_test!(multi_store_snapshot_chaos, |seed| {
	// A paginated AsOf{V} scan drained one item at a time must hold the exact snapshot even while
	// commits above V and flushes at or below V land between batch pulls.
	snapshot::drive(
		seed,
		snapshot::Params {
			keyspace: 220,
			seed_commits: 60,
			deltas_max: 12,
			remove_pct: 22,
			interleave_pct: 70,
			commit_vs_flush_pct: 60,
		},
	);
});

chaos_test!(multi_store_random_chaos, |seed| {
	// The sweeps above pin fixed configurations; this one draws its parameters from the seed. A failure
	// reports the RESOLVED parameters, which are what a regression pins - the master seed stops meaning
	// the same thing the moment the parameter generator changes.
	workload::drive_random(seed);
});

#[test]
fn multi_store_concurrency_stress() {
	// A fixed seed keeps each thread's INTENDED op stream reproducible; thread scheduling is not. The run
	// loop varies CONC_SEED across invocations for broader coverage; on failure the seed is in the message.
	let seed = std::env::var("CONC_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(0xC0FFEE);
	concurrency::run(seed, concurrency::Config::default());
}
