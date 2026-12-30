// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::{AssertUnwindSafe, catch_unwind};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_model::key::operator::state::GroupStateKey;
use reifydb_store_api::operator::types::{DropMarker, StagedWrite};
use reifydb_value::util::cowvec::CowVec;

use crate::{
	persistent::sqlite::{
		SqlitePersistent,
		tests::{
			NEIGHBOUR, OP, extremum, flush, get, group, keys, latest, left, open, remove, right, row, scan,
			set, with_conn,
		},
	},
	types::FlushBatch,
};

fn encoded(keys: impl IntoIterator<Item = GroupStateKey>) -> Vec<EncodedKey> {
	let mut keys: Vec<EncodedKey> = keys.into_iter().map(GroupStateKey::into_encoded).collect();
	keys.sort();
	keys
}

fn seed_three_groups() -> SqlitePersistent {
	let store = open();
	let mut writes = Vec::new();
	for g in [group(7), group(9)] {
		for key in [left(g, 1), left(g, 2), right(g, 1), extremum(g, b"x")] {
			writes.push((OP, key.clone(), StagedWrite::Set(row("op"))));
			writes.push((NEIGHBOUR, key, StagedWrite::Set(row("neighbour"))));
		}
	}
	writes.push((OP, latest(group(7)), StagedWrite::Set(row("root"))));
	flush(&store, writes);
	store
}

#[test]
fn a_flush_writes_every_group_of_the_batch() {
	let store = open();
	flush(
		&store,
		vec![
			(OP, left(group(7), 1), StagedWrite::Set(row("seven"))),
			(OP, left(group(9), 2), StagedWrite::Set(row("nine"))),
		],
	);
	assert_eq!(scan(&store, OP).len(), 2, "every group in the batch must reach the table, not just the first");
}

#[test]
fn a_flushed_tombstone_deletes_the_row_rather_than_storing_a_none() {
	let store = open();
	set(&store, OP, &left(group(7), 1), "live");
	remove(&store, OP, &left(group(7), 1));
	assert!(
		scan(&store, OP).is_empty(),
		"a removal must delete the durable row; leaving it behind resurrects state the operator deleted"
	);
}

#[test]
fn a_flushed_row_survives_the_round_trip_through_its_payload() {
	let store = open();
	set(&store, OP, &left(group(7), 1), "payload");

	let stored = get(&store, OP, &left(group(7), 1)).expect("the row");
	let restored = EncodedPodRow::from(EncodedBytes(CowVec::new(stored)));
	assert_eq!(
		String::from_utf8(restored.body().to_vec()).expect("utf8"),
		"payload",
		"the payload round trip carries the pod header, so reading back the body alone would truncate the row"
	);
}

#[test]
fn a_drop_removes_every_row_of_the_operator_and_none_of_another() {
	// One shared table holds every operator, so a drop keyed wrongly wipes a neighbour or leaves rows behind.
	let store = seed_three_groups();
	let neighbour_before = keys(&store, NEIGHBOUR);
	assert_eq!(keys(&store, OP).len(), 9, "precondition: the operator holds rows in several groups and keyspaces");

	let mut batch = FlushBatch::default();
	batch.drops.push(DropMarker::OperatorState(OP));
	store.flush_batch(&batch);

	assert!(keys(&store, OP).is_empty(), "every row of the dropped operator must be gone");
	assert_eq!(keys(&store, NEIGHBOUR), neighbour_before, "the neighbour must keep every row");
	assert_eq!(store.occupied_operators().unwrap(), vec![NEIGHBOUR]);
	set(&store, OP, &left(group(7), 1), "after");
	assert_eq!(get(&store, OP, &left(group(7), 1)).as_deref(), Some(row("after").as_slice()));
}

#[test]
fn a_drop_runs_before_the_writes_of_its_own_flush() {
	// Applied after the writes, the drop would erase the operator's first rows of its new life.
	let store = open();
	for n in 0..5 {
		set(&store, OP, &left(group(7), n), "old");
	}
	let mut batch = FlushBatch::default();
	batch.drops.push(DropMarker::OperatorState(OP));
	batch.writes.push((OP, left(group(7), 1), StagedWrite::Set(row("new"))));
	store.flush_batch(&batch);

	assert_eq!(keys(&store, OP), encoded([left(group(7), 1)]));
	assert_eq!(get(&store, OP, &left(group(7), 1)).as_deref(), Some(row("new").as_slice()));
}

#[test]
fn a_forget_pass_deletes_the_group_from_every_keyspace_and_nothing_else() {
	// The forget is one prefix delete; a wrong prefix leaves rows of a keyspace behind or reaches the next group.
	let store = seed_three_groups();
	let neighbour_before = keys(&store, NEIGHBOUR);

	let mut batch = FlushBatch::default();
	batch.forgotten.push((OP, group(7)));
	store.flush_batch(&batch);

	let survivors = encoded([
		left(group(9), 1),
		left(group(9), 2),
		right(group(9), 1),
		extremum(group(9), b"x"),
		latest(group(7)),
	]);
	assert_eq!(keys(&store, OP), survivors, "exactly the forgotten group's rows go, root rows naming it stay");
	assert_eq!(keys(&store, NEIGHBOUR), neighbour_before, "another operator's copy of the group must stay");
}

#[test]
fn a_row_written_in_the_same_flush_as_its_forget_pass_does_not_survive() {
	let store = open();
	let mut batch = FlushBatch::default();
	batch.writes.push((OP, left(group(7), 1), StagedWrite::Set(row("late"))));
	batch.forgotten.push((OP, group(7)));

	store.flush_batch(&batch);

	assert!(get(&store, OP, &left(group(7), 1)).is_none());
}

#[test]
fn a_forget_pass_of_a_group_with_no_rows_is_harmless() {
	let store = open();
	set(&store, OP, &left(group(9), 1), "kept");
	let mut batch = FlushBatch::default();
	batch.forgotten.push((OP, group(7)));

	store.flush_batch(&batch);

	assert_eq!(keys(&store, OP), encoded([left(group(9), 1)]));
}

#[test]
fn a_crash_inside_the_flush_rolls_back_the_writes_and_the_forget_pass_together() {
	let store = open();
	let doomed = left(group(7), 1);
	let written_late = left(group(9), 1);
	set(&store, OP, &doomed, "data");
	with_conn(&store, |conn| {
		conn.execute_batch(
			r#"CREATE TRIGGER crash BEFORE DELETE ON "operator_state" BEGIN SELECT RAISE(ABORT, 'crash'); END;"#,
		)
		.unwrap();
	});
	let mut batch = FlushBatch::default();
	batch.writes.push((OP, written_late.clone(), StagedWrite::Set(row("new"))));
	batch.forgotten.push((OP, group(7)));

	let crashed = catch_unwind(AssertUnwindSafe(|| store.flush_batch(&batch)));

	assert!(crashed.is_err(), "precondition: the trigger must fail the flush, or this proves nothing");
	assert!(get(&store, OP, &doomed).is_some(), "the group must be back after the rollback");
	assert!(get(&store, OP, &written_late).is_none(), "the write must not land without the forget pass");
}
