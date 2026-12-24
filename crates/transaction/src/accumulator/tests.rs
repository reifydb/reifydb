// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_model::interface::catalog::id::object::{TableId, ViewId};

use super::*;

fn empty_batch() -> Vec<Row> {
	Vec::new()
}

#[test]
fn test_pending_objects_dedupes_and_keeps_first_seen_order() {
	let mut accumulator = ChangeAccumulator::new();
	let table = ObjectId::Table(TableId::persistent(1));
	let view = ObjectId::View(ViewId(2));

	accumulator.track(table, Diff::insert(empty_batch()));
	accumulator.track(view, Diff::insert(empty_batch()));
	accumulator.track(table, Diff::insert(empty_batch()));

	assert_eq!(
		accumulator.pending_objects(),
		vec![table, view],
		"repeat writes to an object must not duplicate it"
	);
}

#[test]
fn test_pending_objects_empty() {
	assert!(ChangeAccumulator::new().pending_objects().is_empty());
}

#[test]
fn test_new_cursor_is_zero_so_first_pass_sees_every_entry() {
	let mut accumulator = ChangeAccumulator::new();
	assert_eq!(accumulator.cursor(), 0);

	let table = ObjectId::Table(TableId::persistent(1));
	accumulator.track(table, Diff::insert(empty_batch()));
	let seen: Vec<ObjectId> =
		accumulator.entries_from(accumulator.cursor()).iter().map(|(object, _)| *object).collect();
	assert_eq!(seen, vec![table]);
}

#[test]
fn test_entries_from_cursor_skips_entries_already_processed() {
	let mut accumulator = ChangeAccumulator::new();
	let first = ObjectId::Table(TableId::persistent(1));
	let second = ObjectId::Table(TableId::persistent(2));
	let third = ObjectId::View(ViewId(3));

	accumulator.track(first, Diff::insert(empty_batch()));
	accumulator.track(second, Diff::insert(empty_batch()));
	accumulator.set_cursor(2);
	accumulator.track(third, Diff::insert(empty_batch()));

	assert_eq!(accumulator.cursor(), 2);
	let seen: Vec<ObjectId> =
		accumulator.entries_from(accumulator.cursor()).iter().map(|(object, _)| *object).collect();
	assert_eq!(seen, vec![third], "entries before the cursor were already processed and must not be seen again");
}

#[test]
fn test_truncate_below_cursor_clamps_it_so_new_entries_are_not_skipped() {
	let mut accumulator = ChangeAccumulator::new();
	for id in 1..=3 {
		accumulator.track(ObjectId::Table(TableId::persistent(id)), Diff::insert(empty_batch()));
	}
	accumulator.set_cursor(3);

	accumulator.truncate(1);
	assert_eq!(accumulator.cursor(), 1, "a cursor past the end would skip entries tracked after rollback");

	let replacement = ObjectId::View(ViewId(9));
	accumulator.track(replacement, Diff::insert(empty_batch()));
	let seen: Vec<ObjectId> =
		accumulator.entries_from(accumulator.cursor()).iter().map(|(object, _)| *object).collect();
	assert_eq!(seen, vec![replacement]);
}

#[test]
fn test_truncate_above_cursor_keeps_it_so_processed_entries_are_not_reprocessed() {
	let mut accumulator = ChangeAccumulator::new();
	for id in 1..=3 {
		accumulator.track(ObjectId::Table(TableId::persistent(id)), Diff::insert(empty_batch()));
	}
	accumulator.set_cursor(1);

	accumulator.truncate(2);
	assert_eq!(accumulator.cursor(), 1);
}

#[test]
fn test_take_changes_from_below_cursor_clamps_cursor_to_offset() {
	let mut accumulator = ChangeAccumulator::new();
	for id in 1..=3 {
		accumulator.track(ObjectId::Table(TableId::persistent(id)), Diff::insert(empty_batch()));
	}
	accumulator.set_cursor(3);

	accumulator.take_changes_from(1, CommitVersion(1), DateTime::default(), &BTreeMap::new()).unwrap();
	assert_eq!(accumulator.len(), 1);
	assert_eq!(accumulator.cursor(), 1, "the cursor must never point past the remaining entries");
}

#[test]
fn test_clear_resets_cursor_so_later_entries_are_not_skipped() {
	let mut accumulator = ChangeAccumulator::new();
	accumulator.track(ObjectId::Table(TableId::persistent(1)), Diff::insert(empty_batch()));
	accumulator.set_cursor(1);

	accumulator.clear();
	assert_eq!(accumulator.cursor(), 0);
}

#[test]
#[should_panic(expected = "accumulator cursor 2 past accumulator length 1")]
fn test_set_cursor_past_length_panics_because_it_would_skip_future_entries() {
	let mut accumulator = ChangeAccumulator::new();
	accumulator.track(ObjectId::Table(TableId::persistent(1)), Diff::insert(empty_batch()));
	accumulator.set_cursor(2);
}
