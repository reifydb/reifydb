// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread::spawn;

use super::*;

fn lowest_fresh_seed(taken: impl IntoIterator<Item = u64>) -> u64 {
	let lowest_taken = taken.into_iter().map(key).min().expect("at least one taken seed");
	let fresh = [0u64, u64::MAX].into_iter().min_by_key(|seed| key(*seed)).unwrap();
	assert!(key(fresh) < lowest_taken, "the fresh key must sort before every scanned key");
	fresh
}

#[test]
fn a_key_is_in_the_filter_before_the_flush_lets_go_of_it() {
	// Adding keys after settle leaves a window where neither the buffer nor the filter holds a flushed row.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([1]));
	let settle = Arc::new(SettleGate::default());
	let system = ActorSystem::testing(Clock::testing());
	let store = open_probed(&system, &config, Arc::new(Gate::default()), FlushProbe::Testing(settle.clone()));
	assert!(found(&store, 1));
	wait_builds(&system, &store, 1);
	apply(&store, &inserts([2]));
	settle.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	settle.wait_reached();
	let seen = found(&store, 2);
	settle.release();
	flusher.join().unwrap();
	assert!(seen, "a key flushed and settled must already be in the filter");
}

#[test]
fn a_key_in_sqlite_is_found_while_the_boot_build_runs_and_after_it_lands() {
	// A filter that answers absent before its first scan finished hides every row written in an earlier life.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([7]));
	let gate = Gate::holding(|_| true);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 7), "the boot read must reach sqlite before any build exists");
	gate.wait_reached();
	assert!(found(&store, 7), "a not ready filter must send the miss to sqlite");
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, 7), "the built filter must hold every key the scan saw");
	assert!(!found(&store, 8));
}

#[test]
fn a_key_flushed_while_the_build_scans_past_it_is_found_after_the_swap() {
	// The scan cursor is already past the fresh key, so only the insert path can put it in the new filter.
	let (config, _guard) = SqliteConfig::in_memory();
	let taken = 1..=(FILTER_SCAN_SLICE as u64 + 100);
	first_life(&config, &inserts(taken.clone()));
	let fresh = lowest_fresh_seed(taken.clone());
	let gate = Gate::holding(|len| len == FILTER_SCAN_SLICE);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	gate.wait_reached();
	apply(&store, &inserts([fresh]));
	store.flush_all();
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, fresh), "a key flushed behind the scan cursor must survive the swap");
	assert_eq!(all_found(&store, taken), Vec::<u64>::new(), "every scanned key must stay present");
}

#[test]
fn a_key_flushed_after_the_scan_ends_but_before_the_swap_is_found() {
	// Between the last page and the swap nothing scans, so the flush must feed the filter that is about to go live.
	let (config, _guard) = SqliteConfig::in_memory();
	let taken = 1..=10u64;
	first_life(&config, &inserts(taken.clone()));
	let fresh = lowest_fresh_seed(taken.clone());
	let gate = Gate::holding(|len| len < FILTER_SCAN_SLICE);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	gate.wait_reached();
	apply(&store, &inserts([fresh]));
	store.flush_all();
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, fresh), "a key flushed after the final page must be in the swapped filter");
	assert_eq!(all_found(&store, taken), Vec::<u64>::new());
}

#[test]
fn a_dropped_operator_recreated_under_its_id_finds_keys_written_after_the_drop() {
	// A build that began before the drop must not swap its stale filter into the recreated operator.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([1]));
	let gate = Gate::holding(|_| true);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	gate.wait_reached();
	store.drop_operator(OP).unwrap();
	apply(&store, &inserts([2]));
	store.flush_all();
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, 2), "a key written after the drop must be found by the recreated operator");
	assert!(!found(&store, 1), "a key of the dropped operator must stay gone");
}
