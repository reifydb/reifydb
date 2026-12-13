// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::{AssertUnwindSafe, catch_unwind};

use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				due::{
					CustomManagedLatest, CustomManagedLatestKey, ForgetPassQueue,
					ForgetPassQueueKey,
				},
				join::{JoinLeft, JoinRight},
			},
			state::group::GroupId,
			traits::Keyspace,
		},
		typed::direction::{Asc, Desc},
	},
};
use reifydb_filter::size::FilterSize;
use reifydb_runtime::shutdown::Shutdown;
use reifydb_sqlite::SqliteConfig;
use reifydb_value::{
	util::{cowvec::CowVec, hash::Hash128},
	value::row_number::RowNumber,
};

use crate::{
	persistent::{
		PersistentTier,
		size::EstimatedState,
		sqlite::{
			SqlitePersistent,
			tests::{encode, get, open, remove_one, scan, set_one, with_conn},
			typed::table_of,
		},
	},
	resident::FILTER_KEYS_MIN,
	types::{DropMarker, FlushBatch, StagedWrite},
};

const OP: OperatorId = OperatorId(1);

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn suffix(n: u64) -> Asc<RowNumber> {
	Asc(RowNumber(n))
}

#[test]
fn a_flush_writes_every_group_into_the_keyspaces_own_table() {
	let store = open();

	let mut batch = FlushBatch::default();
	let seven = encode::<JoinLeft>(&JoinLeft::join(GroupId::hashed(Hash128(7)), suffix(1)));
	let nine = encode::<JoinLeft>(&JoinLeft::join(GroupId::hashed(Hash128(9)), suffix(2)));
	batch.writes.push((OP, seven, StagedWrite::Set(row("seven"))));
	batch.writes.push((OP, nine, StagedWrite::Set(row("nine"))));
	store.flush_batch(&batch);

	let rows = scan::<JoinLeft>(&store, OP);
	assert_eq!(rows.len(), 2, "every group in the bucket must reach the table, not just the first");
}

#[test]
fn a_flushed_tombstone_deletes_the_row_rather_than_storing_a_none() {
	let store = open();
	let key = JoinLeft::join(GroupId::hashed(Hash128(7)), suffix(1));

	set_one::<JoinLeft>(&store, OP, &key, b"live");
	remove_one::<JoinLeft>(&store, OP, &key);

	assert!(
		scan::<JoinLeft>(&store, OP).is_empty(),
		"a removal must delete the durable row; leaving it behind resurrects state the operator deleted"
	);
}

#[test]
fn a_flushed_row_survives_the_round_trip_through_its_payload() {
	let store = open();
	let key = JoinLeft::join(GroupId::hashed(Hash128(7)), suffix(1));

	set_one::<JoinLeft>(&store, OP, &key, b"payload");

	let stored = get::<JoinLeft>(&store, OP, &key).expect("the row");
	let restored = EncodedPodRow::from(EncodedBytes(CowVec::new(stored)));
	assert_eq!(
		String::from_utf8(restored.body().to_vec()).expect("utf8"),
		"payload",
		"the payload round trip carries the pod header, so reading back the body alone would truncate the row"
	);
}

#[test]
fn a_drop_empties_the_operators_tables_and_a_later_write_reuses_them() {
	let store = open();
	let neighbour = OperatorId(2);
	let key = JoinLeft::join(GroupId::hashed(Hash128(7)), suffix(1));
	set_one::<JoinLeft>(&store, OP, &key, b"before");
	set_one::<JoinLeft>(&store, neighbour, &key, b"neighbour");
	let mut batch = FlushBatch::default();
	batch.drops.push(DropMarker::OperatorState(OP));
	store.flush_batch(&batch);
	assert!(scan::<JoinLeft>(&store, OP).is_empty());
	assert!(store.occupied_keyspaces(OP).unwrap().is_empty());
	assert_eq!(get::<JoinLeft>(&store, neighbour, &key).as_deref(), Some(b"neighbour".as_slice()));
	set_one::<JoinLeft>(&store, OP, &key, b"after");
	assert_eq!(get::<JoinLeft>(&store, OP, &key).as_deref(), Some(b"after".as_slice()));
}

fn group(n: u128) -> GroupId {
	GroupId::hashed(Hash128(n))
}

#[test]
fn a_forget_pass_deletes_the_group_from_every_keyspace_and_nothing_else() {
	let store = open();
	let neighbour = OperatorId(2);
	let left = JoinLeft::join(group(7), suffix(1));
	let right = JoinRight::join(group(7), suffix(1));
	let other_group = JoinLeft::join(group(9), suffix(1));
	set_one::<JoinLeft>(&store, OP, &left, b"gone");
	set_one::<JoinRight>(&store, OP, &right, b"gone");
	set_one::<JoinLeft>(&store, OP, &other_group, b"keep");
	set_one::<JoinLeft>(&store, neighbour, &left, b"keep");

	let mut batch = FlushBatch::default();
	batch.forgotten.push((OP, group(7)));
	store.flush_batch(&batch);

	assert!(get::<JoinLeft>(&store, OP, &left).is_none());
	assert!(get::<JoinRight>(&store, OP, &right).is_none());
	assert!(get::<JoinLeft>(&store, OP, &other_group).is_some(), "another group must stay");
	assert!(get::<JoinLeft>(&store, neighbour, &left).is_some(), "another operator must stay");
}

#[test]
fn a_row_written_in_the_same_flush_as_its_forget_pass_does_not_survive() {
	let store = open();
	let key = JoinLeft::join(group(7), suffix(1));
	let mut batch = FlushBatch::default();
	batch.writes.push((OP, encode::<JoinLeft>(&key), StagedWrite::Set(row("late"))));
	batch.forgotten.push((OP, group(7)));

	store.flush_batch(&batch);

	assert!(get::<JoinLeft>(&store, OP, &key).is_none());
}

#[test]
fn a_forget_pass_of_a_group_with_no_table_is_harmless() {
	let store = open();
	let mut batch = FlushBatch::default();
	batch.forgotten.push((OP, group(7)));

	store.flush_batch(&batch);

	assert!(scan::<JoinLeft>(&store, OP).is_empty());
}

#[test]
fn a_crash_inside_the_flush_rolls_back_the_writes_and_the_forget_pass_together() {
	let store = open();
	let doomed = JoinLeft::join(group(7), suffix(1));
	let written_late = JoinLeft::join(group(9), suffix(1));
	set_one::<JoinLeft>(&store, OP, &doomed, b"data");
	with_conn(&store, |conn| {
		conn.execute_batch(&format!(
			r#"CREATE TRIGGER crash BEFORE DELETE ON "{}" BEGIN SELECT RAISE(ABORT, 'crash'); END;"#,
			table_of(JoinLeft::NAME, OP)
		))
		.unwrap();
	});
	let mut batch = FlushBatch::default();
	batch.writes.push((OP, encode::<JoinLeft>(&written_late), StagedWrite::Set(row("new"))));
	batch.forgotten.push((OP, group(7)));

	let crashed = catch_unwind(AssertUnwindSafe(|| store.flush_batch(&batch)));

	assert!(crashed.is_err(), "precondition: the trigger must fail the flush, or this proves nothing");
	assert!(get::<JoinLeft>(&store, OP, &doomed).is_some(), "the group must be back after the rollback");
	assert!(
		get::<JoinLeft>(&store, OP, &written_late).is_none(),
		"the write must not land without the forget pass"
	);
}

fn forget(store: &SqlitePersistent, groups: impl IntoIterator<Item = u128>) {
	let mut batch = FlushBatch::default();
	batch.forgotten.extend(groups.into_iter().map(|n| (OP, group(n))));
	store.flush_batch(&batch);
}

#[test]
fn a_forgotten_group_leaves_the_row_count_with_every_row_sqlite_deletes_for_it() {
	// Queue and latest rows are encoded under the root group, so matching on that group must miss them and the
	// count never comes down.
	let store = open();
	for n in [7, 9] {
		set_one::<JoinLeft>(&store, OP, &JoinLeft::join(group(n), suffix(1)), b"row");
		set_one::<ForgetPassQueue>(
			&store,
			OP,
			&ForgetPassQueueKey {
				group: Desc(group(n)),
			},
			b"queued",
		);
		set_one::<CustomManagedLatest>(
			&store,
			OP,
			&CustomManagedLatestKey {
				group: Desc(group(n)),
			},
			b"latest",
		);
	}
	set_one::<JoinLeft>(&store, OperatorId(2), &JoinLeft::join(group(7), suffix(1)), b"neighbour");
	assert_eq!(store.estimated_rows(), 7);

	forget(&store, [7]);

	let left = scan::<JoinLeft>(&store, OP).len()
		+ scan::<ForgetPassQueue>(&store, OP).len()
		+ scan::<CustomManagedLatest>(&store, OP).len()
		+ scan::<JoinLeft>(&store, OperatorId(2)).len();
	assert_eq!(left, 4, "precondition: sqlite deletes all three rows of the group");
	assert_eq!(store.estimated_rows(), 4);
}

#[test]
fn a_dropped_operator_leaves_the_row_count_and_its_later_writes_enter_it() {
	// The drop runs before the writes of the same flush, so counting it after them must lose the new row.
	let store = open();
	for n in 0..5 {
		set_one::<JoinLeft>(&store, OP, &JoinLeft::join(group(7), suffix(n)), b"old");
	}
	set_one::<JoinLeft>(&store, OperatorId(2), &JoinLeft::join(group(7), suffix(1)), b"neighbour");

	let mut batch = FlushBatch::default();
	batch.drops.push(DropMarker::OperatorState(OP));
	let key = encode::<JoinLeft>(&JoinLeft::join(group(7), suffix(1)));
	batch.writes.push((OP, key, StagedWrite::Set(row("new"))));
	store.flush_batch(&batch);

	assert_eq!(scan::<JoinLeft>(&store, OP).len(), 1, "precondition: only the new row is stored");
	assert_eq!(store.estimated_rows(), 2);
}

#[test]
fn a_row_written_and_forgotten_in_one_flush_is_never_counted() {
	let store = open();
	let mut batch = FlushBatch::default();
	let key = encode::<JoinLeft>(&JoinLeft::join(group(7), suffix(1)));
	batch.writes.push((OP, key, StagedWrite::Set(row("late"))));
	batch.forgotten.push((OP, group(7)));

	store.flush_batch(&batch);

	assert_eq!(store.estimated_rows(), 0, "a forget applied before the writes must count a row that is gone");
}

#[test]
fn a_flush_that_cannot_save_its_row_count_keeps_neither_the_rows_nor_the_count() {
	// Saved in another transaction the count must drift from the rows after a crash, without any error.
	let (config, _guard) = SqliteConfig::in_memory();
	let store = SqlitePersistent::new(config.clone());
	set_one::<JoinLeft>(&store, OP, &JoinLeft::join(group(7), suffix(1)), b"kept");
	with_conn(&store, |conn| {
		conn.execute_batch(
			r#"CREATE TRIGGER crash BEFORE INSERT ON "state_size_sample" BEGIN SELECT RAISE(ABORT, 'crash'); END;"#,
		)
		.unwrap();
	});

	let lost = JoinLeft::join(group(7), suffix(2));
	let crashed = catch_unwind(AssertUnwindSafe(|| set_one::<JoinLeft>(&store, OP, &lost, b"lost")));

	assert!(crashed.is_err(), "precondition: the trigger must fail the flush");
	assert_eq!(scan::<JoinLeft>(&store, OP).len(), 1);
	assert_eq!(store.estimated_rows(), 1);
	store.shutdown().unwrap();
	assert_eq!(SqlitePersistent::new(config).estimated_rows(), 1);
}

#[test]
fn forgetting_half_the_groups_halves_a_sampled_row_count_across_a_restart() {
	// Past the sample size the count is scaled up, so one entry kept for a forgotten group must count many times.
	let (config, _guard) = SqliteConfig::in_memory();
	let store = SqlitePersistent::new(config.clone());
	let mut batch = FlushBatch::default();
	for n in 0..200u128 {
		for at in 0..100 {
			let key = encode::<JoinLeft>(&JoinLeft::join(group(n), suffix(at)));
			batch.writes.push((OP, key, StagedWrite::Set(row("row"))));
		}
	}
	store.flush_batch(&batch);
	let before = store.estimated_rows();
	assert!((18_000..=22_000).contains(&before), "20000 rows are stored, {before} are estimated");

	forget(&store, 0..100);

	let after = store.estimated_rows();
	assert!((9_000..=11_000).contains(&after), "10000 rows are stored, {after} are estimated");
	store.shutdown().unwrap();
	assert_eq!(SqlitePersistent::new(config).estimated_rows(), after, "a restart must not change the count");
}

#[test]
fn a_small_operator_store_gets_the_smallest_filter() {
	// Without the minimum a filter for ten rows fills after a few more writes and rescans the store each time.
	let store = open();
	for n in 0..10 {
		set_one::<JoinLeft>(&store, OP, &JoinLeft::join(group(7), suffix(n)), b"row");
	}
	assert_eq!(store.estimated_rows(), 10);

	let size = EstimatedState::new(PersistentTier::Sqlite(store));

	assert_eq!(size.size_keys().keys(), FILTER_KEYS_MIN);
}
