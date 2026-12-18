// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{Stream, derive, resolve_from};

#[test]
fn a_pinned_seed_at_index_zero_gives_the_pair_of_the_fresh_run_that_printed_it() {
	// The replay line carries only SEED, so a failure at any iteration must come back whole from it.
	let fresh = resolve_from(None, 1, "scenario", 7);
	let replay = resolve_from(Some(fresh.workload), 2, "scenario", 0);
	assert_eq!(replay, fresh);
}

#[test]
fn fresh_seeds_differ_by_scenario_name_and_by_index() {
	// Without name and index in the seed, every scenario and iteration would explore the same point.
	let base = resolve_from(None, 1, "a", 0);
	assert_ne!(base, resolve_from(None, 1, "b", 0));
	assert_ne!(base, resolve_from(None, 1, "a", 1));
}

#[test]
fn fresh_workload_and_schedule_seeds_are_never_the_same_number() {
	// Equal seeds would tie input and actor order together and hide half the pairs.
	let seeds = resolve_from(None, 1, "a", 0);
	assert_ne!(seeds.workload, seeds.schedule);
}

#[test]
fn a_pinned_workload_seed_keeps_the_schedule_seed_free() {
	// Pinning the input must still vary the actor order across iterations.
	let first = resolve_from(Some(42), 1, "a", 0);
	let second = resolve_from(Some(42), 1, "a", 1);
	assert_eq!(first.workload, second.workload);
	assert_ne!(first.schedule, second.schedule);
}

#[test]
fn derive_is_stable_and_depends_on_the_salt() {
	// Each generation stage draws from derive(seed, stage); equal outputs would merge two streams.
	assert_eq!(derive(9, 1), derive(9, 1));
	assert_ne!(derive(9, 1), derive(9, 2));
}

#[test]
fn a_stream_gives_the_same_numbers_forever() {
	// Pins store only seeds, so a changed stream would make every pin test a different run.
	assert_eq!(derive(42, 1), 0x7eb3b394ac9efc29);
	let mut stream = Stream::new(42, 1);
	assert_eq!(
		[stream.next_u64(), stream.next_u64(), stream.next_u64()],
		[0x2791839b6c9caf25, 0x9181fd2f7c34bf42, 0x2e8b6f8178ae687]
	);
}

#[test]
fn two_salts_give_two_independent_streams() {
	// Each generation stage owns a salt; shared draws would let one stage shift another.
	let mut first = Stream::new(42, 1);
	let mut second = Stream::new(42, 2);
	assert_ne!([first.next_u64(), first.next_u64()], [second.next_u64(), second.next_u64()]);
}

#[test]
fn below_stays_under_the_bound_and_reaches_every_value() {
	// A draw at or over the bound would index out of range; a value never drawn is a coverage hole.
	let mut stream = Stream::new(7, 0);
	let mut seen = [false; 5];
	for _ in 0..200 {
		seen[stream.below(5) as usize] = true;
	}
	assert_eq!(seen, [true; 5]);
}

#[test]
fn chance_is_never_true_at_zero_hits_and_always_true_at_full_hits() {
	// An op switched off by a zero rate must never be drawn.
	let mut stream = Stream::new(7, 0);
	for _ in 0..200 {
		assert!(!stream.chance(0, 10));
		assert!(stream.chance(10, 10));
	}
}

#[test]
fn pick_returns_only_listed_items() {
	// Picking must never invent a value outside the list.
	let mut stream = Stream::new(7, 0);
	let items = [3, 5, 8];
	for _ in 0..50 {
		assert!(items.contains(stream.pick(&items)));
	}
}
