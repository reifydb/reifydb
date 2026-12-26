// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice};

use reifydb_codec::row::bytes::write_storage_time;
use reifydb_flow::{operator::sink::RowWrite, writer::series::SeriesRowAddress};
use reifydb_model::{
	actors::pending::PendingWrite,
	delta::RemoveVisibility,
	interface::catalog::{id::object::ViewId, storage::StorageId},
	key::{
		any::TaggedKey,
		operator::{
			keyspace::{row_ttl::RowTtlEntryKey, timer::TimerWheelKey},
			state::KeyspaceId,
		},
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	state::{row_ttl::block::Block, typed::SuffixBytes},
};
use reifydb_store_operator::api::Flush;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{util::cowvec::CowVec, value::identity::IdentityId};

use super::{source::AddressKind, *};
use crate::{
	timer::wheel::TimerWheel,
	transaction::{operator_queue::OperatorQueueExtension, substrate::tests::persist, tests::FlowTxn},
};

const T0: i64 = 1_000_000_000_000;
const HOUR: i64 = 3_600 * 1_000_000_000;
const HALF: i64 = HOUR / 2;
const SECOND: i64 = 1_000_000_000;
const MILLI: i64 = 1_000_000;
const VIEW: StorageId = StorageId::View(ViewId(1));

fn p1() -> Partition {
	Partition::from_encoded(&[1])
}

fn p2() -> Partition {
	Partition::from_encoded(&[2])
}

fn source(kind: AddressKind, partitioned: bool) -> KeySource {
	KeySource {
		storage: VIEW,
		kind,
		partitioned,
	}
}

fn row_ttl(eviction: EvictionVisibility) -> RowTtl {
	RowTtl::new(
		OperatorId(1),
		ViewId(1),
		Duration::from_hours(1).unwrap(),
		eviction,
		source(AddressKind::Row, false),
	)
}

fn row_write(row: u64, time: i64) -> RowWrite {
	RowWrite {
		partition: None,
		row: RowNumber(row),
		key: RowKey::encoded(VIEW, RowNumber(row)),
		time: Some(DateTime::from_nanos(time)),
		previous: None,
	}
}

enum ViewChange {
	Written(RowWrite),
	Cleared(RowNumber),
	ClearedKey(EncodedKey),
}

fn view_row(time: DateTime) -> EncodedBytes {
	let mut bytes = vec![0; SHAPE_HEADER_SIZE];
	write_storage_time(&mut bytes, time);
	EncodedBytes(CowVec::new(bytes))
}

fn track(ttl: &mut RowTtl, txn: &mut DeferredTransaction, changes: Vec<ViewChange>) {
	// A clear is unobserved, otherwise row_removes would count it as a ttl cut.
	let mut writes = RowWrites::default();
	for change in changes {
		match change {
			ViewChange::Written(mut write) => {
				let time = write.time.unwrap();
				let stored = txn.get(slice::from_ref(&write.key)).unwrap().pop().flatten();
				write.previous = stored.map(|row| stored_time(&row).unwrap());
				txn.pending_mut().insert(vec![write.key.clone()], vec![view_row(time)]);
				writes.changes.push(write);
			}
			ViewChange::Cleared(row) => txn.pending_mut().remove_unobserved(RowKey::encoded(VIEW, row)),
			ViewChange::ClearedKey(key) => txn.pending_mut().remove_unobserved(key),
		}
	}
	ttl.track(txn, writes).unwrap();
}

fn commit(engine: &TestEngine, txn: &mut DeferredTransaction) {
	let pending = txn.take_pending();
	let mut cmd = engine.begin_command(IdentityId::system()).unwrap();
	for (key, write) in pending.rows_ordered() {
		let key = TaggedKey::decode(key).unwrap();
		match write {
			PendingWrite::Set(row) => cmd.set(vec![(key, row.clone())]).unwrap(),
			PendingWrite::Remove {
				..
			} => cmd.remove(vec![(key, None)]).unwrap(),
		};
	}
	cmd.commit().unwrap();
	persist(&engine.inner().operator_state(), &pending);
}

fn written(row: u64, time: i64) -> Vec<ViewChange> {
	vec![ViewChange::Written(row_write(row, time))]
}

fn fire(ttl: &mut RowTtl, txn: &mut DeferredTransaction, due: i64) -> Option<OperatorOutput> {
	let timer = Timer {
		due: DateTime::from_nanos(due),
		kind: TimerKind::RowTtl,
		key: ttl.timer_key(),
	};
	ttl.on_timer(txn, &timer).unwrap().output
}

fn row_removes(txn: &DeferredTransaction) -> Vec<(EncodedKey, PendingWrite)> {
	txn.pending
		.rows_ordered()
		.filter(|(key, write)| {
			matches!(
				TaggedKey::decode(key),
				Some(TaggedKey::Row(_) | TaggedKey::PartitionedRow(_) | TaggedKey::SeriesRow(_))
			) && matches!(
				write,
				PendingWrite::Remove {
					announce: RemoveVisibility::Announced | RemoveVisibility::Silent
				}
			)
		})
		.map(|(key, write)| (key.clone(), write.clone()))
		.collect()
}

#[test]
fn an_update_moves_the_expiry_to_the_new_time() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(1, T0 + HALF));

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "the first due must no longer cut the row");
	assert!(row_removes(&txn).is_empty(), "a refreshed row must survive its old due");

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_some(), "the moved due must cut the row");
	let removes = row_removes(&txn);
	assert_eq!(removes.len(), 1, "the row must be cut exactly once: {removes:?}");
	assert_eq!(removes[0].0, RowKey::encoded(VIEW, RowNumber(1)), "the cut must hit the written key");
}

#[test]
fn a_cleared_row_is_never_cut() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, vec![ViewChange::Cleared(RowNumber(1))]);

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "a cleared row must have no due left");
	assert!(row_removes(&txn).is_empty(), "a cleared row must never be cut");
}

#[test]
fn a_row_written_then_cleared_in_one_change_keeps_no_due() {
	// a due left behind for a row the change already removed is cut later against a row that no longer exists
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, vec![ViewChange::Written(row_write(1, T0)), ViewChange::Cleared(RowNumber(1))]);

	assert!(
		fire(&mut ttl, &mut txn, T0 + HOUR).is_none(),
		"the row was removed inside the change, so nothing is due"
	);
	assert!(row_removes(&txn).is_empty(), "a row removed inside the change must never be cut");
}

#[test]
fn a_row_cleared_then_written_in_one_change_keeps_its_due() {
	// the last change to a row wins, so a row written back after its clear must still expire
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, vec![ViewChange::Cleared(RowNumber(1)), ViewChange::Written(row_write(1, T0))]);

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_some(), "the row written back is due and must be cut");
	assert_eq!(row_removes(&txn).len(), 1, "the row written back is cut exactly once");
}

fn cut_visibility(eviction: EvictionVisibility) -> Vec<PendingWrite> {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(eviction);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0));
	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_some(), "both rows are due at the timer");
	row_removes(&txn).into_iter().map(|(_, write)| write).collect()
}

#[test]
fn a_visible_cut_announces_every_remove() {
	let removes = cut_visibility(EvictionVisibility::Visible);
	assert_eq!(removes.len(), 2, "both due rows must be cut: {removes:?}");
	assert!(
		removes.iter().all(|write| matches!(
			write,
			PendingWrite::Remove {
				announce: RemoveVisibility::Announced
			}
		)),
		"a visible cut must announce every remove: {removes:?}"
	);
}

#[test]
fn a_silent_cut_never_reaches_the_change_feed() {
	let removes = cut_visibility(EvictionVisibility::Silent);
	assert_eq!(removes.len(), 2, "both due rows must be cut: {removes:?}");
	assert!(
		removes.iter().all(|write| matches!(
			write,
			PendingWrite::Remove {
				announce: RemoveVisibility::Silent
			}
		)),
		"a silent cut must keep every remove silent: {removes:?}"
	);
}

#[test]
fn a_row_without_time_is_refused() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let writes = RowWrites {
		changes: vec![RowWrite {
			time: None,
			..row_write(1, T0)
		}],
	};
	assert!(ttl.track(&mut txn, writes).is_err(), "a ttl row without #time must be an error");
}

fn cleared(row: u64) -> Vec<ViewChange> {
	vec![ViewChange::Cleared(RowNumber(row))]
}

fn armed(ttl: &RowTtl, txn: &mut DeferredTransaction) -> Option<i64> {
	TimerWheel::armed(ttl.operator, txn, TimerKind::RowTtl, &ttl.timer_key()).unwrap().map(|due| due.to_nanos())
}

fn assert_armed_is_earliest(ttl: &RowTtl, txn: &mut DeferredTransaction) {
	let earliest = entry_dues(ttl, txn).first().map(|(due, _)| *due);
	assert_eq!(armed(ttl, txn), earliest, "the armed due must be the earliest live entry due");
}

#[test]
fn a_write_that_leaves_the_armed_row_alone_keeps_its_timer() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0 + HALF));
	track(&mut ttl, &mut txn, written(3, T0 + HOUR));

	track(&mut ttl, &mut txn, written(3, T0 + HOUR + HALF));

	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must stay on the untouched earliest row");
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn a_fire_on_the_moved_armed_row_arms_the_next_earliest() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0 + HALF));
	assert_armed_is_earliest(&ttl, &mut txn);

	track(&mut ttl, &mut txn, written(1, T0 + HOUR));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must stay until it fires");
	assert_armed_is_earliest(&ttl, &mut txn);

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "the moved due must cut nothing");
	assert!(row_removes(&txn).is_empty(), "the moved row must survive its first due");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HALF + HOUR), "the timer must move to the second row");
	assert_armed_is_earliest(&ttl, &mut txn);

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_some(), "the second row must be cut at its due");
	let removes = row_removes(&txn);
	assert_eq!(removes.len(), 1, "only the second row must be cut: {removes:?}");
	assert_eq!(removes[0].0, RowKey::encoded(VIEW, RowNumber(2)), "the cut must hit the second row");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 2 * HOUR), "the timer must move to the moved row");
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn a_fire_on_the_cleared_armed_row_arms_the_next_earliest() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0 + HALF));

	track(&mut ttl, &mut txn, cleared(1));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must stay until it fires");
	assert_armed_is_earliest(&ttl, &mut txn);

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "the cleared row's due must cut nothing");
	assert!(row_removes(&txn).is_empty(), "a cleared row must never be announced as cut");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HALF + HOUR), "the timer must move to the row that is left");
	assert_armed_is_earliest(&ttl, &mut txn);

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_some(), "the row that is left must be cut at its due");
	let removes = row_removes(&txn);
	assert_eq!(removes.len(), 1, "only the row that is left must be cut: {removes:?}");
	assert_eq!(removes[0].0, RowKey::encoded(VIEW, RowNumber(2)), "the cut must hit the row that is left");
}

#[test]
fn a_fire_that_leaves_no_entry_disarms() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));

	track(&mut ttl, &mut txn, cleared(1));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must stay until it fires");
	assert_armed_is_earliest(&ttl, &mut txn);

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "the cleared row's due must cut nothing");
	assert!(row_removes(&txn).is_empty(), "a cleared row must never be announced as cut");
	assert_eq!(armed(&ttl, &mut txn), None, "no entry left must mean no armed due");
	assert_armed_is_earliest(&ttl, &mut txn);

	track(&mut ttl, &mut txn, written(2, T0 + HALF));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HALF + HOUR), "the next first row must arm its due");
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn a_row_due_before_the_armed_one_rearms_earlier() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + HALF));

	track(&mut ttl, &mut txn, written(2, T0));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must move to the earlier due");
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn clearing_one_of_two_rows_with_the_same_due_keeps_the_timer() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0));
	track(&mut ttl, &mut txn, written(3, T0 + HALF));

	track(&mut ttl, &mut txn, cleared(1));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the row that shares the due must keep the timer");
	assert_armed_is_earliest(&ttl, &mut txn);

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_some(), "the shared due must still cut the row that is left");
	let removes = row_removes(&txn);
	assert_eq!(removes.len(), 1, "only the row that stayed must be cut: {removes:?}");
	assert_eq!(removes[0].0, RowKey::encoded(VIEW, RowNumber(2)), "the cut must hit the row that stayed");
}

#[test]
fn rewriting_the_armed_row_with_the_same_time_keeps_the_timer() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0 + HALF));

	track(&mut ttl, &mut txn, written(1, T0));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "an unchanged due must keep the timer");
	assert_armed_is_earliest(&ttl, &mut txn);
}

fn partitioned_row_ttl() -> RowTtl {
	RowTtl::new(
		OperatorId(1),
		ViewId(1),
		Duration::from_hours(1).unwrap(),
		EvictionVisibility::Visible,
		source(AddressKind::Row, true),
	)
}

fn series_row_ttl() -> RowTtl {
	RowTtl::new(
		OperatorId(1),
		ViewId(1),
		Duration::from_hours(1).unwrap(),
		EvictionVisibility::Visible,
		source(AddressKind::Series, false),
	)
}

fn series_key(row: u64, address: u64) -> EncodedKey {
	SeriesRowAddress {
		storage: VIEW,
		partition: None,
		variant_tag: None,
		key: address,
		sequence: row,
	}
	.encoded()
}

fn partition_key(partition: Partition, row: u64) -> EncodedKey {
	PartitionedRowKey::encoded(VIEW, partition, RowNumber(row))
}

fn written_in(partition: Partition, row: u64, time: i64) -> Vec<ViewChange> {
	vec![ViewChange::Written(RowWrite {
		key: partition_key(partition.clone(), row),
		partition: Some(partition),
		..row_write(row, time)
	})]
}

#[test]
fn a_fire_on_a_partitions_cleared_last_row_reports_it_and_arms_the_next_row_of_the_view() {
	// no row of the partition is cut, so an outcome built from cut rows alone never reports it emptied.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));
	track(&mut ttl, &mut txn, written_in(p2(), 2, T0 + HALF));

	track(&mut ttl, &mut txn, vec![ViewChange::ClearedKey(partition_key(p1(), 1))]);
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must stay until it fires");

	let outcome = fire_all(&mut ttl, &mut txn, T0 + HOUR);
	assert!(outcome.output.is_none(), "the cleared row's due must cut nothing");
	assert!(row_removes(&txn).is_empty(), "no row of either partition may be cut by the cleared due");
	assert_eq!(outcome.emptied, vec![p1()], "the partition whose last row was cleared must be reported");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HALF + HOUR), "the timer must move to the row that is left");
}

#[test]
fn one_fire_cuts_the_due_rows_of_every_partition_under_their_own_keys() {
	// a row cut under its neighbour's partition finds nothing, so the row stays in the view forever.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));
	track(&mut ttl, &mut txn, written_in(p1(), 2, T0 + HALF));
	track(&mut ttl, &mut txn, written_in(p2(), 3, T0));

	let outcome = fire_all(&mut ttl, &mut txn, T0 + HOUR);

	let mut removed: Vec<EncodedKey> = row_removes(&txn).into_iter().map(|(key, _)| key).collect();
	removed.sort();
	let mut expected = vec![partition_key(p1(), 1), partition_key(p2(), 3)];
	expected.sort();
	assert_eq!(removed, expected, "exactly the due row of each partition must be cut");
	assert_eq!(outcome.emptied, vec![p2()], "only the partition without a row left is empty");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HALF + HOUR), "the timer must move to the row that is left");
}
#[test]
fn a_timer_later_than_the_armed_due_still_cuts_every_row_due_by_then() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(2, T0 + HALF));
	track(&mut ttl, &mut txn, written(3, T0 + 2 * HOUR));

	assert!(fire(&mut ttl, &mut txn, T0 + 2 * HOUR).is_some(), "the late timer must cut the rows due by then");
	assert_eq!(row_removes(&txn).len(), 2, "both rows due before the late timer must be cut");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 3 * HOUR), "the timer must move to the row that is left");
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn a_cut_that_fills_its_page_keeps_a_timer_for_the_rows_left() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let rows = CUT_PAGE as u64 + 1;
	let mut writes = Vec::new();
	for row in 1..=rows {
		writes.extend(written(row, T0));
	}
	track(&mut ttl, &mut txn, writes);

	let due = DateTime::from_nanos(T0 + HOUR);
	let fired = TimerWheel::pop_due(ttl.operator, &mut txn, due, 16).unwrap();
	assert_eq!(fired.len(), 1, "the sink must hold one timer at the shared due");
	assert!(ttl.on_timer(&mut txn, &fired[0]).unwrap().output.is_some(), "the fire must cut a page of rows");
	assert_eq!(row_removes(&txn).len(), CUT_PAGE, "one fire must cut exactly one page");

	let again = TimerWheel::pop_due(ttl.operator, &mut txn, due, 16).unwrap();
	assert_eq!(again.len(), 1, "the row past the cut page must still have a timer on the wheel");
	ttl.on_timer(&mut txn, &again[0]).unwrap();
	assert_eq!(row_removes(&txn).len(), rows as usize, "the second fire must cut the row that was left");
	assert_armed_is_earliest(&ttl, &mut txn);
}

fn entry_dues(ttl: &RowTtl, txn: &mut DeferredTransaction) -> Vec<(i64, u64)> {
	txn.operator_queue_peek(ttl.operator, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, Bound::Unbounded, 64)
		.into_iter()
		.map(|(key, _)| RowTtlEntryKey::from_suffix_bytes(key.as_slice()).unwrap())
		.map(|key| (key.due.0.to_nanos(), key.first_row.0.0))
		.collect()
}

#[test]
fn a_row_moved_later_leaves_its_index_entry_alone() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));

	track(&mut ttl, &mut txn, written(1, T0 + HALF));

	assert_eq!(entry_dues(&ttl, &mut txn), vec![(T0 + HOUR, 1)], "the entry must stay at its first due");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must stay at the first due");
}

#[test]
fn a_fire_on_a_moved_row_cuts_nothing_and_arms_its_real_due() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(1, T0 + HALF));

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "the stale due must cut nothing");
	assert!(row_removes(&txn).is_empty(), "a refreshed row must survive its stale due");
	assert_eq!(entry_dues(&ttl, &mut txn), vec![(T0 + HALF + HOUR, 1)], "the entry must move to the real due");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HALF + HOUR), "the timer must move to the real due");

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_some(), "the real due must cut the row");
	assert_eq!(row_removes(&txn).len(), 1, "the row must be cut exactly once");
	assert_eq!(armed(&ttl, &mut txn), None, "no entry left must mean no armed due");
}

#[test]
fn a_row_moved_later_then_earlier_then_later_is_cut_once_at_its_real_due() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + HALF));
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(1, T0 + 2 * HOUR));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the timer must sit on the earliest entry");

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_none(), "two stale entries must cut nothing");
	assert!(row_removes(&txn).is_empty(), "the row must survive both stale dues");
	assert_eq!(entry_dues(&ttl, &mut txn), vec![(T0 + 3 * HOUR, 1)], "one entry must be left at the real due");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 3 * HOUR), "the timer must move to the real due");

	assert!(fire(&mut ttl, &mut txn, T0 + 3 * HOUR).is_some(), "the real due must cut the row");
	assert_eq!(row_removes(&txn).len(), 1, "the row must be cut exactly once");
	assert_eq!(armed(&ttl, &mut txn), None, "no entry left must mean no armed due");
}

#[test]
fn a_late_fire_cuts_a_moved_row_whose_real_due_has_passed() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, written(1, T0 + HALF));

	assert!(fire(&mut ttl, &mut txn, T0 + 2 * HOUR).is_some(), "a row past its real due must be cut");
	assert_eq!(row_removes(&txn).len(), 1, "the row must be cut exactly once");
	assert!(entry_dues(&ttl, &mut txn).is_empty(), "a cut row must leave no entry");
	assert_eq!(armed(&ttl, &mut txn), None, "no entry left must mean no armed due");
}

#[test]
fn a_page_full_of_stale_entries_keeps_a_timer_for_the_entries_left() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let rows = CUT_PAGE as u64 + 1;
	let mut first = Vec::new();
	let mut moved = Vec::new();
	for row in 1..=rows {
		first.extend(written(row, T0));
		moved.extend(written(row, T0 + HOUR));
	}
	track(&mut ttl, &mut txn, first);
	track(&mut ttl, &mut txn, moved);

	let due = DateTime::from_nanos(T0 + HOUR);
	let fired = TimerWheel::pop_due(ttl.operator, &mut txn, due, 16).unwrap();
	assert_eq!(fired.len(), 1, "the sink must hold one timer at the stale due");
	assert!(
		ttl.on_timer(&mut txn, &fired[0]).unwrap().output.is_none(),
		"a page of stale entries must cut nothing"
	);

	let again = TimerWheel::pop_due(ttl.operator, &mut txn, due, 16).unwrap();
	assert_eq!(again.len(), 1, "the stale entry past the page must still have a timer on the wheel");
	assert!(ttl.on_timer(&mut txn, &again[0]).unwrap().output.is_none(), "the last stale entry must cut nothing");
	assert!(row_removes(&txn).is_empty(), "no moved row may be cut at its stale due");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 2 * HOUR), "the timer must move to the real due");
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn a_next_due_lookup_cuts_the_one_due_row_and_leaves_every_later_entry_queued() {
	// A fire that pops past its due, or drops an entry it did not cut, leaves the wrong count behind.
	let entries = 4_096u64;
	let engine = TestEngine::new();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let mut seed = engine.flow_txn().clock_millis(0).deferred();
	let mut writes = Vec::new();
	for row in 1..=entries {
		writes.extend(written(row, T0 + row as i64 * SECOND));
	}
	track(&mut ttl, &mut seed, writes);
	commit(&engine, &mut seed);

	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	assert!(fire(&mut ttl, &mut txn, T0 + SECOND + HOUR).is_some(), "the fire must cut the first row");
	assert_eq!(row_removes(&txn).len(), 1, "only the first row must be cut");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 2 * SECOND + HOUR), "the timer must move to the second row");
	assert_eq!(entries_in(&ttl, &mut txn, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY), entries as usize - 1);
}

#[test]
fn a_fire_beside_many_moved_rows_cuts_one_row_and_keeps_one_entry_per_moved_row() {
	// A fire that drops or duplicates the stale entries of moved rows leaves a count other than one per moved row.
	let moved = 4_096u64;
	let engine = TestEngine::new();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let mut seed = engine.flow_txn().clock_millis(0).deferred();
	let mut writes = Vec::new();
	for row in 1..=moved + 1 {
		writes.extend(written(row, T0 + row as i64 * SECOND));
	}
	track(&mut ttl, &mut seed, writes);
	commit(&engine, &mut seed);

	let mut update = engine.flow_txn().clock_millis(0).deferred();
	let mut writes = Vec::new();
	for row in 2..=moved + 1 {
		writes.extend(written(row, T0 + HOUR + row as i64 * SECOND));
	}
	track(&mut ttl, &mut update, writes);
	commit(&engine, &mut update);
	engine.inner().operator_state().flush_all();

	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	assert!(fire(&mut ttl, &mut txn, T0 + SECOND + HOUR).is_some(), "the fire must cut the first row");
	assert_eq!(row_removes(&txn).len(), 1, "only the first row must be cut");
	assert_eq!(
		armed(&ttl, &mut txn),
		Some(T0 + HOUR + 2 * SECOND),
		"the timer must move to the stale entry of the earliest moved row"
	);
	assert_eq!(entries_in(&ttl, &mut txn, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY), moved as usize);
	assert_armed_is_earliest(&ttl, &mut txn);
}

#[test]
fn a_fire_cuts_only_the_due_rows_and_leaves_every_row_not_yet_due_queued() {
	// A fire that pops entries not yet due loses them, so the count left falls below the later rows.
	let later = 4_096u64;
	let engine = TestEngine::new();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let mut seed = engine.flow_txn().clock_millis(0).deferred();
	let mut writes = Vec::new();
	for row in 1..=3 {
		writes.extend(written(row, T0 + row as i64 * SECOND));
	}
	for row in 4..=later + 3 {
		writes.extend(written(row, T0 + 2 * HOUR + row as i64 * SECOND));
	}
	track(&mut ttl, &mut seed, writes);
	commit(&engine, &mut seed);

	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	assert!(fire(&mut ttl, &mut txn, T0 + 3 * SECOND + HOUR).is_some(), "the fire must cut the three due rows");
	assert_eq!(row_removes(&txn).len(), 3, "only the rows due by the timer must be cut");
	assert_eq!(
		armed(&ttl, &mut txn),
		Some(T0 + 3 * HOUR + 4 * SECOND),
		"the timer must move to the earliest later row"
	);
	assert_eq!(entries_in(&ttl, &mut txn, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY), later as usize);
}

fn entries_in(ttl: &RowTtl, txn: &mut DeferredTransaction, queue: KeyspaceId) -> usize {
	txn.operator_queue_peek(ttl.operator, queue, Bound::Unbounded, usize::MAX).len()
}

fn fire_all(ttl: &mut RowTtl, txn: &mut DeferredTransaction, due: i64) -> TimerOutcome {
	let timer = Timer {
		due: DateTime::from_nanos(due),
		kind: TimerKind::RowTtl,
		key: ttl.timer_key(),
	};
	ttl.on_timer(txn, &timer).unwrap()
}

#[test]
fn the_last_row_of_a_partition_expiring_reports_the_partition_emptied() {
	// one fire can empty several partitions, a single report would leave the others registered forever.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));
	track(&mut ttl, &mut txn, written_in(p2(), 2, T0));

	let outcome = fire_all(&mut ttl, &mut txn, T0 + HOUR);

	assert!(outcome.output.is_some(), "the rows must be cut");
	assert_eq!(outcome.emptied, vec![p1(), p2()], "every partition whose last row expired must be reported once");
	assert_eq!(armed(&ttl, &mut txn), None, "no row is left to arm for");
}

#[test]
fn a_partition_that_still_holds_a_row_is_never_reported_emptied() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));
	track(&mut ttl, &mut txn, written_in(p1(), 2, T0 + HALF));

	let first = fire_all(&mut ttl, &mut txn, T0 + HOUR);
	assert!(first.output.is_some(), "the older row must be cut");
	assert_eq!(first.emptied, vec![], "one row survives, so the partition is not empty");

	let second = fire_all(&mut ttl, &mut txn, T0 + HALF + HOUR);
	assert_eq!(second.emptied, vec![p1()], "the partition is empty once its last row is cut");
}

#[test]
fn a_refreshed_row_keeps_its_partition_from_being_reported_emptied() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0 + HALF));

	let outcome = fire_all(&mut ttl, &mut txn, T0 + HOUR);

	assert!(outcome.output.is_none(), "the refreshed row must survive its old due");
	assert_eq!(outcome.emptied, vec![], "a partition holding a refreshed row is not empty");
}

#[test]
fn an_unpartitioned_sink_never_reports_an_emptied_partition() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	let timer = Timer {
		due: DateTime::from_nanos(T0 + HOUR),
		kind: TimerKind::RowTtl,
		key: ttl.timer_key(),
	};

	let outcome = ttl.on_timer(&mut txn, &timer).unwrap();

	assert!(outcome.output.is_some(), "the row must be cut");
	assert_eq!(outcome.emptied, vec![]);
}

#[test]
fn a_cleared_row_written_back_expires_only_at_its_new_time() {
	// The entry of the cleared row is still there, so a cut that trusts its time removes the new row early.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0));
	track(&mut ttl, &mut txn, cleared(1));
	track(&mut ttl, &mut txn, written(1, T0 + HALF));

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "the old row's due must cut nothing");
	assert!(row_removes(&txn).is_empty(), "the row written back must survive the old row's due");

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_some(), "the new due must cut the row");
	assert_eq!(row_removes(&txn).len(), 1, "the row must be cut exactly once");
	assert_eq!(armed(&ttl, &mut txn), None, "no entry left must mean no armed due");
}

#[test]
fn an_update_that_keeps_the_time_writes_no_operator_state() {
	// Window rows keep their time on every update, so any state write here is paid once per input row.
	let engine = TestEngine::new();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let mut seed = engine.flow_txn().clock_millis(0).deferred();
	track(&mut ttl, &mut seed, written(1, T0));
	assert!(seed.pending.state_sorted().next().is_some(), "precondition: a new row must write its entry");
	commit(&engine, &mut seed);

	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	track(&mut ttl, &mut txn, written(1, T0));
	assert_eq!(txn.pending.state_sorted().count(), 0, "an unchanged time must write no operator state");
	assert_eq!(entry_dues(&ttl, &mut txn), vec![(T0 + HOUR, 1)], "the row must never lose its entry");
}

#[test]
fn a_late_fire_that_finds_an_outdated_key_first_still_cuts_the_row_under_its_new_key() {
	// The entry for the old key comes first, so counting it as the row's turn drops the entry for the new key.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = series_row_ttl();
	track(&mut ttl, &mut txn, vec![moved_write(1, 100, T0)]);
	track(&mut ttl, &mut txn, vec![ViewChange::ClearedKey(series_key(1, 100)), moved_write(1, 101, T0 + HALF)]);
	assert_eq!(
		entry_dues(&ttl, &mut txn),
		vec![(T0 + HOUR, 1), (T0 + HALF + HOUR, 1)],
		"precondition: one fire must find both entries"
	);

	assert!(fire(&mut ttl, &mut txn, T0 + HALF + HOUR).is_some(), "the row must be cut at its due");
	let removes = row_removes(&txn);
	assert_eq!(removes.len(), 1, "the row must be cut exactly once: {removes:?}");
	assert_eq!(removes[0].0, series_key(1, 101), "the cut must hit the row under its new key");
	assert!(entry_dues(&ttl, &mut txn).is_empty(), "a cut row must leave no entry");
}

fn wheel(ttl: &RowTtl, txn: &mut DeferredTransaction) -> Vec<(i64, Vec<u8>)> {
	txn.operator_queue_peek(ttl.operator, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, Bound::Unbounded, 4_096)
		.into_iter()
		.map(|(key, _)| TimerWheelKey::from_suffix_bytes(key.as_slice()).unwrap())
		.filter(|key| key.kind.0 == TimerKind::RowTtl)
		.map(|key| (key.due.0.to_nanos(), key.key.0.as_bytes().to_vec()))
		.collect()
}

fn queued_in(ttl: &RowTtl, txn: &mut DeferredTransaction, partition: Partition) -> Vec<(i64, u64)> {
	queued_rows(ttl, txn)
		.into_iter()
		.filter(|row| row.partition.as_ref() == Some(&partition))
		.map(|row| (row.due.to_nanos(), row.row.0))
		.collect()
}

fn queued_rows(ttl: &RowTtl, txn: &mut DeferredTransaction) -> Vec<BlockRow> {
	txn.operator_queue_peek(ttl.operator, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, Bound::Unbounded, usize::MAX)
		.into_iter()
		.flat_map(|(key, payload)| {
			let second = RowTtlEntryKey::from_suffix_bytes(key.as_slice()).unwrap().due.0;
			Block::decode(second, &payload).unwrap().into_rows()
		})
		.collect()
}

#[test]
fn track_keeps_one_timer_per_view_at_its_earliest_due() {
	// a second wheel entry fires a cut at a due whose rows are gone and doubles every dispatch scan.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	let timer = |due: i64| vec![(due, Vec::new())];
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0 + HALF));
	assert_eq!(wheel(&ttl, &mut txn), timer(T0 + HALF + HOUR));

	track(&mut ttl, &mut txn, written_in(p2(), 2, T0));
	assert_eq!(
		wheel(&ttl, &mut txn),
		timer(T0 + HOUR),
		"an earlier due of another partition must move the one timer, not add a second"
	);

	track(&mut ttl, &mut txn, written_in(p1(), 3, T0 + HOUR));
	assert_eq!(wheel(&ttl, &mut txn), timer(T0 + HOUR), "a later due must leave the timer");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR), "the unique map must name the one wheel entry");
	assert_eq!(
		queued_in(&ttl, &mut txn, p1()),
		vec![(T0 + HALF + HOUR, 1), (T0 + 2 * HOUR, 3)],
		"every tracked row must stay queued"
	);
	assert_eq!(queued_in(&ttl, &mut txn, p2()), vec![(T0 + HOUR, 2)]);
}

#[test]
fn a_partitioned_cut_pops_about_a_page_and_rearms_at_the_entry_left() {
	// a cut past its page drops rows nobody cuts again, a timer that is not re-armed leaves them forever.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	let rows = 2 * CUT_PAGE as u64;
	let mut writes = Vec::new();
	for row in 1..=rows {
		let partition = if row % 2 == 0 {
			p1()
		} else {
			p2()
		};
		writes.extend(written_in(partition, row, T0));
	}
	writes.extend(written_in(p1(), rows + 1, T0 + 2 * HOUR));
	track(&mut ttl, &mut txn, writes);

	let outcome = fire_all(&mut ttl, &mut txn, T0 + HOUR);

	let cut = row_removes(&txn).len();
	assert!((CUT_PAGE..rows as usize).contains(&cut), "one fire must cut about one page, not {cut} rows");
	assert_eq!(outcome.emptied, vec![], "partitions with entries left are not empty");
	assert_eq!(queued_rows(&ttl, &mut txn).len(), rows as usize + 1 - cut, "only the cut rows may leave the queue");
	assert_eq!(wheel(&ttl, &mut txn), vec![(T0 + HOUR, Vec::new())], "the timer must sit at the rows left behind");

	let rest = fire_all(&mut ttl, &mut txn, T0 + HOUR);
	assert_eq!(row_removes(&txn).len(), rows as usize);
	assert_eq!(rest.emptied, vec![p2()], "the partition with a later row must stay");
	assert_eq!(wheel(&ttl, &mut txn), vec![(T0 + 3 * HOUR, Vec::new())]);
}

#[test]
fn a_cut_repushes_a_moved_row_at_its_real_due_and_arms_there() {
	// A popped entry of a row moved later is its only entry, so a cut that drops it leaves the row to live forever.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0 + HALF));
	assert_eq!(queued_in(&ttl, &mut txn, p1()), vec![(T0 + HOUR, 1)], "precondition: a later move adds no entry");

	let outcome = fire_all(&mut ttl, &mut txn, T0 + HOUR);

	assert!(outcome.output.is_none(), "the moved row must survive its old due");
	assert!(row_removes(&txn).is_empty(), "the moved row must not be cut");
	assert_eq!(outcome.emptied, vec![], "a partition holding a moved row is not empty");
	assert_eq!(
		queued_in(&ttl, &mut txn, p1()),
		vec![(T0 + HALF + HOUR, 1)],
		"the row must be re-pushed at its due"
	);
	assert_eq!(wheel(&ttl, &mut txn), vec![(T0 + HALF + HOUR, Vec::new())], "the timer must follow it");
}

#[test]
fn cutting_a_views_last_entry_leaves_no_timer_and_reports_its_partition_emptied() {
	// A timer left on an empty view fires forever; an emptied flag on a non-empty one drops live ring state.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0));

	let fired = TimerWheel::pop_due(ttl.operator, &mut txn, DateTime::from_nanos(T0 + HOUR), 16).unwrap();
	assert_eq!(fired.len(), 1, "precondition: the view holds one timer");
	let outcome = ttl.on_timer(&mut txn, &fired[0]).unwrap();

	assert!(outcome.output.is_some(), "the row must be cut");
	assert_eq!(outcome.emptied, vec![p1()], "the partition must be reported emptied");
	assert!(queued_in(&ttl, &mut txn, p1()).is_empty(), "the cut entry must leave the queue");
	assert!(wheel(&ttl, &mut txn).is_empty(), "an empty view must hold no wheel entry");
	assert_eq!(armed(&ttl, &mut txn), None, "an empty view must leave no unique map entry");
}

fn moved_write(row: u64, address: u64, time: i64) -> ViewChange {
	ViewChange::Written(RowWrite {
		partition: None,
		row: RowNumber(row),
		key: series_key(row, address),
		time: Some(DateTime::from_nanos(time)),
		previous: None,
	})
}

fn block_lens(ttl: &RowTtl, txn: &mut DeferredTransaction) -> Vec<usize> {
	txn.operator_queue_peek(ttl.operator, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, Bound::Unbounded, usize::MAX)
		.into_iter()
		.map(|(key, payload)| {
			let due = RowTtlEntryKey::from_suffix_bytes(key.as_slice()).unwrap().due.0;
			Block::decode(due, &payload).unwrap().len()
		})
		.collect()
}

#[test]
fn a_due_rounds_down_to_its_whole_second_and_a_whole_second_stays() {
	// A bucket past the due hides the batch from the fire at the due, so the row outlives its ttl.
	assert_eq!(due::bucket(DateTime::from_nanos(T0)), DateTime::from_nanos(T0));
	assert_eq!(due::bucket(DateTime::from_nanos(T0 + 1)), DateTime::from_nanos(T0));
	assert_eq!(due::bucket(DateTime::from_nanos(T0 + SECOND - 1)), DateTime::from_nanos(T0));
	assert_eq!(due::bucket(DateTime::from_nanos(-1)), DateTime::from_nanos(-SECOND));
}

#[test]
fn rows_due_within_one_second_share_one_queue_entry() {
	// One entry per row keeps the queue as large as the view, which is the cost batching removes.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let mut writes = Vec::new();
	for row in 1..=3 {
		writes.extend(written(row, T0 + row as i64));
	}
	track(&mut ttl, &mut txn, writes);

	assert_eq!(block_lens(&ttl, &mut txn), vec![3]);
	assert!(fire(&mut ttl, &mut txn, T0 + HOUR + SECOND).is_some(), "the shared second must cut all three rows");
	assert_eq!(row_removes(&txn).len(), 3);
}

#[test]
fn a_row_is_armed_at_its_exact_due_and_never_cut_before_its_ttl() {
	// A timer armed on the whole second fires early and must cut nothing, or late and outlives the ttl.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + 1));

	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 1 + HOUR));
	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "a fire before the ttl must cut nothing");
	assert!(row_removes(&txn).is_empty());
	assert!(fire(&mut ttl, &mut txn, T0 + 1 + HOUR).is_some(), "the fire at the exact due must cut it");
	assert_eq!(row_removes(&txn).len(), 1);
}

#[test]
fn a_row_moved_to_a_new_address_in_one_change_keeps_one_entry_under_its_new_address() {
	// Keeping both addresses doubles the queue for every series row whose key moves on update.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = series_row_ttl();
	track(
		&mut ttl,
		&mut txn,
		vec![moved_write(1, 100, T0), ViewChange::ClearedKey(series_key(1, 100)), moved_write(1, 200, T0)],
	);

	assert_eq!(block_lens(&ttl, &mut txn), vec![1]);
	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_some());
	assert_eq!(
		row_removes(&txn).into_iter().map(|(key, _)| key).collect::<Vec<_>>(),
		vec![series_key(1, 200)],
		"only the row's new address may be cut"
	);
}

#[test]
fn a_row_moved_by_a_later_change_is_cut_only_at_its_new_address() {
	// A stale copy that errors stops the flow; one that removes something removes a live row.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = series_row_ttl();
	track(&mut ttl, &mut txn, vec![moved_write(2, 100, T0), moved_write(3, 103, T0)]);
	track(
		&mut ttl,
		&mut txn,
		vec![moved_write(1, 101, T0), ViewChange::ClearedKey(series_key(2, 100)), moved_write(2, 200, T0)],
	);

	assert_eq!(block_lens(&ttl, &mut txn), vec![3], "the moved row must replace its old entry");
	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_some());
	let mut removed: Vec<_> = row_removes(&txn).into_iter().map(|(key, _)| key).collect();
	removed.sort();
	let mut expected = vec![series_key(1, 101), series_key(2, 200), series_key(3, 103)];
	expected.sort();
	assert_eq!(removed, expected);
}

#[test]
fn a_change_that_lands_on_a_stored_block_key_keeps_the_stored_rows() {
	// Writing the block over the stored one under the same key drops the stored rows from expiry for good.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = series_row_ttl();
	track(&mut ttl, &mut txn, vec![moved_write(5, 105, T0), moved_write(7, 107, T0)]);
	track(
		&mut ttl,
		&mut txn,
		vec![ViewChange::ClearedKey(series_key(5, 105)), moved_write(5, 205, T0), moved_write(9, 109, T0)],
	);

	assert_eq!(block_lens(&ttl, &mut txn), vec![3]);
	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_some());
	let mut removed: Vec<_> = row_removes(&txn).into_iter().map(|(key, _)| key).collect();
	removed.sort();
	let mut expected = vec![series_key(5, 205), series_key(7, 107), series_key(9, 109)];
	expected.sort();
	assert_eq!(removed, expected);
}

#[test]
fn a_bucket_over_the_page_spills_into_batches_of_at_most_a_page() {
	// An uncapped batch lets one fire cut an unbounded number of rows in one transaction.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	let rows = 2 * CUT_PAGE as u64 + 3;
	let mut writes = Vec::new();
	for row in 1..=rows {
		writes.extend(written(row, T0));
	}
	track(&mut ttl, &mut txn, writes);

	assert_eq!(block_lens(&ttl, &mut txn), vec![CUT_PAGE, CUT_PAGE, 3]);
}

#[test]
fn a_row_due_mid_second_is_armed_and_cut_at_its_own_due() {
	// A due rounded up to the next second leaves the row visible for up to a second past its ttl.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + 500 * MILLI));

	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 500 * MILLI + HOUR), "the timer must sit on the exact due");
	assert!(fire(&mut ttl, &mut txn, T0 + 500 * MILLI + HOUR).is_some(), "the row must be cut at its due");
	assert_eq!(row_removes(&txn).len(), 1);
	assert_eq!(armed(&ttl, &mut txn), None, "no row is left to arm for");
}

#[test]
fn a_fire_on_the_start_of_a_second_never_cuts_a_row_due_later_in_it() {
	// A due rounded down cuts the row up to a second early.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + 500 * MILLI));

	assert!(fire(&mut ttl, &mut txn, T0 + HOUR).is_none(), "nothing is due on the start of the second");
	assert_eq!(row_removes(&txn).len(), 0);
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 500 * MILLI + HOUR), "the timer must move to the exact due");
	assert_eq!(entries_in(&ttl, &mut txn, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY), 1, "the row must stay queued");
}

#[test]
fn a_fire_mid_second_cuts_the_due_row_and_puts_the_later_rows_of_that_second_back() {
	// A fire that drops the rows it did not cut never expires them; one that cuts them all expires them early.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + 100 * MILLI));
	track(&mut ttl, &mut txn, written(2, T0 + 600 * MILLI));
	track(&mut ttl, &mut txn, written(3, T0 + 900 * MILLI));

	assert!(fire(&mut ttl, &mut txn, T0 + 100 * MILLI + HOUR).is_some(), "the first row is due");
	let removes = row_removes(&txn);
	assert_eq!(removes.len(), 1, "only the first row is due: {removes:?}");
	assert_eq!(removes[0].0, RowKey::encoded(VIEW, RowNumber(1)));
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 600 * MILLI + HOUR), "the timer must move to the second row");

	assert!(fire(&mut ttl, &mut txn, T0 + 600 * MILLI + HOUR).is_some(), "the second row is due");
	assert_eq!(row_removes(&txn).len(), 2);
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 900 * MILLI + HOUR), "the timer must move to the third row");

	assert!(fire(&mut ttl, &mut txn, T0 + 900 * MILLI + HOUR).is_some(), "the third row is due");
	assert_eq!(row_removes(&txn).len(), 3);
	assert_eq!(armed(&ttl, &mut txn), None);
	assert_eq!(entries_in(&ttl, &mut txn, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY), 0, "no entry may be left");
}

#[test]
fn one_fire_cuts_every_row_due_by_the_flow_watermark() {
	// A cut that stops at the timer's own due needs one fire per due time and runs out of timer rounds.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	for row in 1..=5u64 {
		track(&mut ttl, &mut txn, written(row, T0 + row as i64 * 300 * MILLI));
	}
	track(&mut ttl, &mut txn, written(6, T0 + 10 * SECOND));

	txn.set_flow_watermark(DateTime::from_nanos(T0 + 2 * SECOND + HOUR));
	assert!(fire(&mut ttl, &mut txn, T0 + 300 * MILLI + HOUR).is_some(), "the fire must cut");
	assert_eq!(row_removes(&txn).len(), 5, "every row due by the watermark must go in the one fire");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 10 * SECOND + HOUR), "the timer must move to the row left");
}

#[test]
fn a_flow_watermark_behind_the_timer_never_holds_a_due_row_back() {
	// A cut line taken from a stale watermark alone leaves the row the timer fired for in the view.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = row_ttl(EvictionVisibility::Visible);
	track(&mut ttl, &mut txn, written(1, T0 + 500 * MILLI));

	txn.set_flow_watermark(DateTime::from_nanos(T0));
	assert!(fire(&mut ttl, &mut txn, T0 + 500 * MILLI + HOUR).is_some(), "the row is due by the timer");
	assert_eq!(row_removes(&txn).len(), 1);
}

#[test]
fn a_mid_second_fire_puts_the_later_rows_of_every_partition_back() {
	// A put back that mixes up partitions is never cut under the right key.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	track(&mut ttl, &mut txn, written_in(p1(), 1, T0 + 100 * MILLI));
	track(&mut ttl, &mut txn, written_in(p1(), 2, T0 + 600 * MILLI));
	track(&mut ttl, &mut txn, written_in(p2(), 3, T0 + 700 * MILLI));

	let outcome = fire_all(&mut ttl, &mut txn, T0 + 100 * MILLI + HOUR);
	assert_eq!(row_removes(&txn).len(), 1, "only the first row of the first partition is due");
	assert_eq!(outcome.emptied, vec![], "both partitions still hold a row");
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + 600 * MILLI + HOUR));
	assert_eq!(queued_in(&ttl, &mut txn, p1()), vec![(T0 + 600 * MILLI + HOUR, 2)]);
	assert_eq!(queued_in(&ttl, &mut txn, p2()), vec![(T0 + 700 * MILLI + HOUR, 3)]);
}

#[test]
fn one_change_that_mixes_partitions_and_seconds_queues_each_row_under_its_own() {
	// Rows arrive in no order, so grouping only neighbours would overwrite one batch with the next.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut ttl = partitioned_row_ttl();
	let mut writes = Vec::new();
	for (partition, row, time) in [
		(p2(), 9, T0 + SECOND),
		(p1(), 4, T0 + SECOND),
		(p1(), 3, T0 + 1),
		(p2(), 1, T0),
		(p1(), 2, T0),
		(p2(), 8, T0 + 1),
		(p1(), 5, T0 + SECOND),
	] {
		writes.extend(written_in(partition, row, time));
	}
	track(&mut ttl, &mut txn, writes);

	assert_eq!(
		queued_in(&ttl, &mut txn, p1()),
		vec![(T0 + HOUR, 2), (T0 + 1 + HOUR, 3), (T0 + SECOND + HOUR, 4), (T0 + SECOND + HOUR, 5)]
	);
	assert_eq!(queued_in(&ttl, &mut txn, p2()), vec![(T0 + HOUR, 1), (T0 + 1 + HOUR, 8), (T0 + SECOND + HOUR, 9)]);
	assert_eq!(armed(&ttl, &mut txn), Some(T0 + HOUR));
	let outcome = fire_all(&mut ttl, &mut txn, T0 + 1 + HOUR);
	assert_eq!(row_removes(&txn).len(), 4, "every row of the first second must be cut, and none of the next");
	assert_eq!(outcome.emptied, vec![], "both partitions hold rows of the next second");
}
