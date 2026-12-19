// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	actors::pending::PendingWrite,
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::row_ttl::{
				PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntry, RowTtlEntryKey,
			},
			state::{GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange},
		},
		typed::direction::Asc,
	},
	state::{batch::StateBatch, operator_queue::DueOperatorQueue, typed::SuffixBytes},
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use crate::transaction::{
	FlowTransaction,
	deferred::DeferredTransaction,
	operator_queue::TxnOperatorQueue,
	scope::scoped_key,
	state::{StateExtension, StateRange},
	substrate::tests::persist,
	tests::FlowTxn,
};

const OP: OperatorId = OperatorId(11);
const ROW_TTL: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY;

type RowTtlQueue = DueOperatorQueue<RowTtlEntry>;
type PartitionedQueue = DueOperatorQueue<PartitionedRowTtlEntry>;

fn key(due: u64, row: u64) -> RowTtlEntryKey {
	RowTtlEntryKey {
		due: Asc(DateTime::from_order(due)),
		row: Asc(RowNumber(row)),
	}
}

fn partitioned(partition: u8, due: u64, row: u64) -> PartitionedRowTtlEntryKey {
	PartitionedRowTtlEntryKey {
		partition: Asc(Partition::from_encoded(&[partition])),
		due: Asc(DateTime::from_order(due)),
		row: Asc(RowNumber(row)),
	}
}

fn lead(partition: u8, due: u64) -> (Partition, DateTime) {
	(Partition::from_encoded(&[partition]), DateTime::from_order(due))
}

fn at(due: u64) -> DateTime {
	DateTime::from_order(due)
}

fn payload(body: &[u8]) -> EncodedPodRow {
	EncodedPodRow::new(body)
}

fn scoped(key: &RowTtlEntryKey) -> EncodedKey {
	scoped_key(OP, &queue_state_key(key))
}

fn queue_state_key(key: &RowTtlEntryKey) -> GroupStateKey {
	GroupStateKey::root(ROW_TTL, key.to_suffix_bytes())
}

fn queue(txn: &mut DeferredTransaction) -> TxnOperatorQueue<'_, DeferredTransaction> {
	TxnOperatorQueue {
		txn,
		operator: OP,
	}
}

fn arm_all(txn: &mut DeferredTransaction, keys: &[RowTtlEntryKey]) {
	RowTtlQueue::arm(&mut queue(txn), keys.iter().map(|key| (*key, payload(b"row"))).collect()).unwrap();
}

fn committed(engine: &TestEngine, keys: &[RowTtlEntryKey]) {
	let mut txn = engine.flow_txn().deferred();
	arm_all(&mut txn, keys);
	persist(&engine.inner().operator_state(), &txn.take_pending());
}

fn popped_keys(popped: Vec<(RowTtlEntryKey, EncodedPodRow)>) -> Vec<RowTtlEntryKey> {
	popped.into_iter().map(|(key, _)| key).collect()
}

fn whole_queue_range() -> GroupStateRange {
	GroupStateRange::Keyspace {
		group: GroupId::ROOT,
		keyspace: ROW_TTL,
		start: Bound::Unbounded,
		end: Bound::Unbounded,
	}
}

#[test]
fn a_push_is_visible_to_the_same_txn_before_commit() {
	// Reads must go to the txn copy; a read of the shared store would miss an arm made earlier in this step.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	RowTtlQueue::arm(&mut queue(&mut txn), vec![(key(20, 1), payload(b"a"))]).unwrap();
	assert_eq!(RowTtlQueue::earliest(&mut queue(&mut txn)).unwrap(), Some(key(20, 1)));
}

#[test]
fn a_pop_removes_the_entry_from_the_copy_and_logs_a_remove_in_pending() {
	// Without the Pending remove the commit log keeps the entry and the next step fires it again.
	let engine = TestEngine::new();
	committed(&engine, &[key(10, 1)]);
	let mut txn = engine.flow_txn().deferred();
	let popped = RowTtlQueue::pop_due(&mut queue(&mut txn), &at(10), usize::MAX).unwrap();
	assert_eq!(popped_keys(popped), vec![key(10, 1)]);
	assert_eq!(RowTtlQueue::earliest(&mut queue(&mut txn)).unwrap(), None);
	assert!(matches!(txn.pending().write_at(&scoped(&key(10, 1))), Some(PendingWrite::Remove { .. })));
}

#[test]
fn a_dropped_txn_leaves_the_shared_queue_store_as_it_was() {
	// A failed commit drops the txn; any change that leaked into the shared store would need an undo.
	let engine = TestEngine::new();
	committed(&engine, &[key(10, 1), key(20, 1)]);
	{
		let mut txn = engine.flow_txn().deferred();
		RowTtlQueue::pop_due(&mut queue(&mut txn), &at(20), usize::MAX).unwrap();
		RowTtlQueue::arm(&mut queue(&mut txn), vec![(key(5, 9), payload(b"new"))]).unwrap();
	}
	let shared = engine.inner().operator_state().operator_queue_snapshot(OP, ROW_TTL);
	assert_eq!(shared.entries(), 2);
	assert!(shared.get(&key(10, 1).to_suffix_bytes()).is_some());
	assert!(shared.get(&key(20, 1).to_suffix_bytes()).is_some());
	assert!(shared.get(&key(5, 9).to_suffix_bytes()).is_none());
}

#[test]
fn a_txn_after_commit_and_apply_sees_the_committed_pops_and_pushes() {
	// The next step snapshots the shared store; it must see what the committer applied, not the old head.
	let engine = TestEngine::new();
	committed(&engine, &[key(10, 1)]);
	let mut first = engine.flow_txn().deferred();
	RowTtlQueue::pop_due(&mut queue(&mut first), &at(10), usize::MAX).unwrap();
	RowTtlQueue::arm(&mut queue(&mut first), vec![(key(30, 2), payload(b"b"))]).unwrap();
	persist(&engine.inner().operator_state(), &first.take_pending());
	let mut second = engine.flow_txn().deferred();
	assert_eq!(RowTtlQueue::earliest(&mut queue(&mut second)).unwrap(), Some(key(30, 2)));
}

#[test]
fn pop_due_returns_every_entry_of_the_leads_up_to_the_cut_in_key_order_and_nothing_after() {
	// A pop past the cut fires an entry early; a pop short of it leaves a due entry behind.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	arm_all(&mut txn, &[key(30, 1), key(10, 3), key(20, 2), key(10, 1)]);
	let popped = RowTtlQueue::pop_due(&mut queue(&mut txn), &at(20), usize::MAX).unwrap();
	assert_eq!(popped_keys(popped), vec![key(10, 1), key(10, 3), key(20, 2)]);
	assert_eq!(RowTtlQueue::earliest(&mut queue(&mut txn)).unwrap(), Some(key(30, 1)));
}

#[test]
fn earliest_moves_to_the_next_live_lead_once_a_whole_lead_is_popped() {
	// An emptied lead left in the copy would pin earliest to a due with no entry.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	arm_all(&mut txn, &[key(10, 1), key(10, 2), key(40, 1)]);
	RowTtlQueue::pop_due(&mut queue(&mut txn), &at(10), usize::MAX).unwrap();
	assert_eq!(RowTtlQueue::earliest(&mut queue(&mut txn)).unwrap(), Some(key(40, 1)));
}

#[test]
fn partitioned_earliest_from_a_partition_ignores_earlier_partitions() {
	// Partition 1 holds the smaller due; a lookup that ignores its bound would answer for the wrong partition.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	PartitionedQueue::arm(&mut queue(&mut txn), vec![(partitioned(1, 10, 1), payload(b"p1"))]).unwrap();
	PartitionedQueue::arm(&mut queue(&mut txn), vec![(partitioned(2, 50, 1), payload(b"p2"))]).unwrap();
	let earliest = PartitionedQueue::earliest_from(&mut queue(&mut txn), &lead(2, 0)).unwrap();
	assert_eq!(earliest, Some(partitioned(2, 50, 1)));
}

#[test]
fn a_partition_bounded_pop_never_takes_entries_of_another_partition() {
	// Row ttl cuts one partition at a time; a pop that crosses evicts rows of a partition whose timer did not fire.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	PartitionedQueue::arm(&mut queue(&mut txn), vec![(partitioned(1, 10, 1), payload(b"p1"))]).unwrap();
	PartitionedQueue::arm(&mut queue(&mut txn), vec![(partitioned(2, 20, 1), payload(b"p2"))]).unwrap();
	PartitionedQueue::arm(&mut queue(&mut txn), vec![(partitioned(3, 5, 1), payload(b"p3"))]).unwrap();
	let popped = PartitionedQueue::pop_range(
		&mut queue(&mut txn),
		Bound::Included(&lead(2, 0)),
		&lead(2, 100),
		usize::MAX,
	)
	.unwrap();
	let keys: Vec<PartitionedRowTtlEntryKey> = popped.into_iter().map(|(key, _)| key).collect();
	assert_eq!(keys, vec![partitioned(2, 20, 1)]);
	assert_eq!(PartitionedQueue::earliest(&mut queue(&mut txn)).unwrap(), Some(partitioned(1, 10, 1)));
}

#[test]
fn a_limit_inside_a_lead_leaves_the_rest_at_the_head_and_the_next_pop_goes_on_from_it() {
	// No cursor exists, so the split lead must stay first or the next round skips or repeats entries.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	arm_all(&mut txn, &[key(10, 1), key(10, 2), key(10, 3), key(10, 4), key(10, 5), key(20, 1)]);
	let first = RowTtlQueue::pop_due(&mut queue(&mut txn), &at(20), 3).unwrap();
	assert_eq!(popped_keys(first), vec![key(10, 1), key(10, 2), key(10, 3)]);
	assert_eq!(RowTtlQueue::earliest(&mut queue(&mut txn)).unwrap(), Some(key(10, 4)));
	let second = RowTtlQueue::pop_due(&mut queue(&mut txn), &at(20), 3).unwrap();
	assert_eq!(popped_keys(second), vec![key(10, 4), key(10, 5), key(20, 1)]);
}

#[test]
fn a_push_classifies_a_key_that_existed_as_true_and_a_new_key_as_false() {
	// A wrong answer makes the committer emit an insert for a replace, and the store's classification check fires.
	let engine = TestEngine::new();
	committed(&engine, &[key(10, 1)]);
	let mut txn = engine.flow_txn().deferred();
	arm_all(&mut txn, &[key(10, 1), key(20, 1)]);
	assert_eq!(txn.pending().pre_at(&scoped(&key(10, 1))), Some(true));
	assert_eq!(txn.pending().pre_at(&scoped(&key(20, 1))), Some(false));
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_get_on_a_queue_key_panics() {
	// d14: a queue read through state would bypass the txn copy and see the stale shared state.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_get(OP, &[queue_state_key(&key(10, 1))]);
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_batch_on_a_queue_key_panics() {
	// d14: a batch read of a queue key would skip the copy like state_get.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_batch(OP, vec![queue_state_key(&key(10, 1))]);
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_write_batch_on_a_queue_key_panics() {
	// d14: a batch write would land in Pending but not in the copy, so the two disagree.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut batch =
		StateBatch::read(vec![queue_state_key(&key(10, 1))], |keys| Ok(vec![None; keys.len()])).unwrap();
	batch.set(0, payload(b"x"));
	let _ = txn.state_write_batch(OP, batch);
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_set_on_a_queue_key_panics() {
	// d14: a set would land in Pending but not in the copy, so this txn would not see it.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_set(OP, vec![(queue_state_key(&key(10, 1)), payload(b"x"))]);
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_remove_on_a_queue_key_panics() {
	// d14: a remove would leave the entry in the copy, so a later pop in this txn returns it again.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_remove(OP, &[queue_state_key(&key(10, 1))]);
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_range_on_a_queue_range_panics() {
	// d14: a range over a queue reads resident and sqlite, which no longer hold queue entries.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_range(OP, StateRange::forward(whole_queue_range(), "test"));
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_first_on_a_queue_range_panics() {
	// d14: state_first over a queue would answer from state, not from the copy.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_first(OP, whole_queue_range(), "test");
}

#[test]
#[should_panic(expected = "queue keyspace")]
fn state_last_on_a_queue_range_panics() {
	// d14: state_last over a queue was the old earliest lookup; it must fail loud, not answer none.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let _ = txn.state_last(OP, whole_queue_range());
}
