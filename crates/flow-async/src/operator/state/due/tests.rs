// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::key::operator::{keyspace::due::RollingAgeOut, state::GroupStateKey};
use reifydb_macro::operator_state;

use super::{DueIndex, due_drop, due_earliest, due_entries, due_set, rolling_age_out_key};
use crate::{operator::state::tests::MockStore, window::engine::group_hash};

#[operator_state]
#[derive(Clone, Debug, PartialEq)]
struct Entry {
	row: u64,
}

fn key(due: u64, group: u32) -> GroupStateKey {
	rolling_age_out_key(due, group_hash(&group).unwrap())
}

#[test]
fn due_serves_only_entries_at_or_below_the_threshold_newest_first() {
	let mut store = MockStore::default();

	for (due, row) in [(10u64, 1u64), (20, 2), (30, 3)] {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row,
			},
		)
		.unwrap();
	}

	let due = due_entries::<RollingAgeOut, Entry>(&mut store, 20, None, 16).unwrap();
	let rows: Vec<u64> = due.iter().map(|(_, e)| e.row).collect();
	assert_eq!(rows, vec![2, 1], "entry 30 is not yet due; 20 (newest due) precedes 10");
}

#[test]
fn a_reader_that_wrote_nothing_still_sees_what_an_earlier_writer_persisted() {
	let mut store = MockStore::default();
	due_set(
		&mut store,
		key(10, 1),
		Entry {
			row: 1,
		},
	)
	.unwrap();

	let due = due_entries::<RollingAgeOut, Entry>(&mut store, 100, None, 16).unwrap();
	assert_eq!(due.len(), 1, "the persisted entry must be visible to a reader that never wrote");
	assert_eq!(
		due[0].1,
		Entry {
			row: 1
		}
	);
}

#[test]
fn a_dropped_key_leaves_only_the_surviving_entry() {
	let mut store = MockStore::default();
	due_set(
		&mut store,
		key(10, 1),
		Entry {
			row: 1,
		},
	)
	.unwrap();
	due_set(
		&mut store,
		key(20, 2),
		Entry {
			row: 2,
		},
	)
	.unwrap();
	due_drop(&mut store, &key(10, 1)).unwrap();

	let due = due_entries::<RollingAgeOut, Entry>(&mut store, 100, None, 16).unwrap();
	assert_eq!(due.len(), 1);
	assert_eq!(due[0].1.row, 2, "only the surviving entry may remain");
}

#[test]
fn due_respects_the_batch_limit() {
	let mut store = MockStore::default();
	for due in 1u64..=5 {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row: due,
			},
		)
		.unwrap();
	}
	let due = due_entries::<RollingAgeOut, Entry>(&mut store, 100, None, 2).unwrap();
	assert_eq!(due.len(), 2, "one call serves at most `limit` entries");
}

#[test]
fn earliest_reports_the_soonest_due_not_the_latest() {
	let mut store = MockStore::default();
	for due in [30u64, 10, 20] {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row: due,
			},
		)
		.unwrap();
	}
	assert_eq!(due_earliest::<RollingAgeOut>(&mut store).unwrap(), Some(10));
}

#[test]
fn earliest_of_an_empty_index_is_none() {
	let mut store = MockStore::default();
	assert_eq!(due_earliest::<RollingAgeOut>(&mut store).unwrap(), None);
}

#[test]
fn a_fresh_index_scans_rather_than_trusting_an_unset_earliest() {
	let mut store = MockStore::default();
	due_set(
		&mut store,
		key(10, 1),
		Entry {
			row: 1,
		},
	)
	.unwrap();

	let mut index = DueIndex::<RollingAgeOut>::default();
	let due = index.due::<Entry>(&mut store, 100, 16).unwrap();
	assert_eq!(due.len(), 1, "an index with no cached earliest must reach the store");
}

#[test]
fn an_uncapped_scan_raises_the_cached_earliest_so_a_lower_threshold_never_reaches_the_store() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();

	assert!(index.due::<Entry>(&mut store, 100, 16).unwrap().is_empty());
	index.settle(&mut store).unwrap();

	due_set(
		&mut store,
		key(50, 1),
		Entry {
			row: 1,
		},
	)
	.unwrap();

	let due = index.due::<Entry>(&mut store, 100, 16).unwrap();
	assert!(due.is_empty(), "a threshold below the raised cached earliest must skip the range scan entirely");
}

#[test]
fn a_set_below_the_cached_earliest_lowers_it_so_the_next_scan_finds_the_entry() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();

	assert!(index.due::<Entry>(&mut store, 100, 16).unwrap().is_empty());
	index.settle(&mut store).unwrap();

	index.set(
		&mut store,
		vec![(
			key(50, 1),
			Entry {
				row: 1,
			},
		)],
	)
	.unwrap();

	let due = index.due::<Entry>(&mut store, 60, 16).unwrap();
	assert_eq!(due.len(), 1, "the entry armed at 50 must be reachable at threshold 60");
	assert_eq!(due[0].1.row, 1);
}

#[test]
fn an_entry_armed_during_a_scan_survives_that_scan_raising_the_cached_earliest() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();

	assert!(index.due::<Entry>(&mut store, 100, 16).unwrap().is_empty());
	index.set(
		&mut store,
		vec![(
			key(50, 1),
			Entry {
				row: 1,
			},
		)],
	)
	.unwrap();
	index.settle(&mut store).unwrap();

	let due = index.due::<Entry>(&mut store, 60, 16).unwrap();
	assert_eq!(due.len(), 1, "the raise must not climb past an entry armed during the scan");
	assert_eq!(due[0].1.row, 1);
}

#[test]
fn a_scan_bounded_by_the_settled_earliest_still_reaches_an_entry_at_the_cached_earliest() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();

	due_set(
		&mut store,
		key(20, 1),
		Entry {
			row: 1,
		},
	)
	.unwrap();
	for (drained, _) in index.due::<Entry>(&mut store, 20, 16).unwrap() {
		due_drop(&mut store, &drained).unwrap();
	}
	index.settle(&mut store).unwrap();

	index.set(
		&mut store,
		vec![(
			key(21, 2),
			Entry {
				row: 2,
			},
		)],
	)
	.unwrap();

	let due = index.due::<Entry>(&mut store, 100, 16).unwrap();
	assert_eq!(due.len(), 1, "the entry armed at the cached earliest must stay inside the bounded scan");
	assert_eq!(due[0].1.row, 2);
}

#[test]
fn a_drained_pass_settles_the_cached_earliest_on_the_next_live_entry_not_one_past_its_threshold() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();

	for (due, row) in [(20u64, 1u64), (50, 2)] {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row,
			},
		)
		.unwrap();
	}

	for (drained, _) in index.due::<Entry>(&mut store, 20, 16).unwrap() {
		due_drop(&mut store, &drained).unwrap();
	}
	index.settle(&mut store).unwrap();

	due_set(
		&mut store,
		key(30, 3),
		Entry {
			row: 3,
		},
	)
	.unwrap();

	assert!(
		index.due::<Entry>(&mut store, 40, 16).unwrap().is_empty(),
		"the cached earliest must sit on the entry at 50, so a threshold of 40 skips the store entirely"
	);
}

#[test]
fn a_drained_pass_leaves_an_entry_above_its_threshold_reachable() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();

	for (due, row) in [(10u64, 1u64), (20, 2), (30, 3)] {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row,
			},
		)
		.unwrap();
	}

	for (drained, _) in index.due::<Entry>(&mut store, 20, 16).unwrap() {
		due_drop(&mut store, &drained).unwrap();
	}
	index.settle(&mut store).unwrap();

	assert!(
		index.due::<Entry>(&mut store, 20, 16).unwrap().is_empty(),
		"the cached earliest sits one past the drained threshold, so 20 must not scan again"
	);

	let due = index.due::<Entry>(&mut store, 30, 16).unwrap();
	assert_eq!(due.len(), 1, "the entry at 30 was never drained and sits above the cached earliest");
	assert_eq!(due[0].1.row, 3);
}

#[test]
fn a_capped_scan_leaves_the_cached_earliest_below_its_own_threshold() {
	let mut store = MockStore::default();
	for due in 1u64..=5 {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row: due,
			},
		)
		.unwrap();
	}

	let mut index = DueIndex::<RollingAgeOut>::default();
	assert_eq!(index.due::<Entry>(&mut store, 100, 2).unwrap().len(), 2);
	index.settle(&mut store).unwrap();

	let due = index.due::<Entry>(&mut store, 100, 16).unwrap();
	assert_eq!(due.len(), 5, "nothing was dropped, so the same threshold must still see every entry");
}

#[test]
fn a_capped_drain_reaches_every_entry_across_successive_scans() {
	let mut store = MockStore::default();
	for due in 1u64..=5 {
		due_set(
			&mut store,
			key(due, due as u32),
			Entry {
				row: due,
			},
		)
		.unwrap();
	}

	let mut index = DueIndex::<RollingAgeOut>::default();
	let mut drained: Vec<u64> = Vec::new();
	for _ in 0..4 {
		let due = index.due::<Entry>(&mut store, 100, 2).unwrap();
		for (index_key, entry) in due {
			due_drop(&mut store, &index_key).unwrap();
			drained.push(entry.row);
		}
		index.settle(&mut store).unwrap();
	}

	drained.sort_unstable();
	assert_eq!(drained, vec![1, 2, 3, 4, 5], "every armed entry must be handed back exactly once");
	assert_eq!(due_earliest::<RollingAgeOut>(&mut store).unwrap(), None, "the index must be empty once drained");
}

#[test]
fn reading_the_earliest_due_tightens_the_cached_earliest_to_what_the_index_holds() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();
	assert_eq!(index.earliest(&mut store).unwrap(), None);

	index.set(
		&mut store,
		vec![(
			key(50, 1),
			Entry {
				row: 1,
			},
		)],
	)
	.unwrap();

	assert_eq!(index.earliest(&mut store).unwrap(), Some(50));
	assert_eq!(
		index.due::<Entry>(&mut store, 100, 16).unwrap().len(),
		1,
		"an entry armed through the index after an empty read must be found by the exact read"
	);
}

#[test]
fn an_index_read_as_empty_gates_every_threshold_until_something_is_armed_through_it() {
	let mut store = MockStore::default();
	let mut index = DueIndex::<RollingAgeOut>::default();
	assert_eq!(index.earliest(&mut store).unwrap(), None);

	due_set(
		&mut store,
		key(50, 1),
		Entry {
			row: 1,
		},
	)
	.unwrap();

	assert!(
		index.due::<Entry>(&mut store, 100, 16).unwrap().is_empty(),
		"an index read as empty must gate until something is armed through it"
	);
}
