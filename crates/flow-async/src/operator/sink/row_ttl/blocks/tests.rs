// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::row_ttl::RowTtlEntryKey,
			state::{GroupStateKey, KeyspaceId},
		},
		typed::direction::Asc,
	},
	state::{
		row_ttl::{
			address::{BlockRow, RowAddress},
			block::{BLOCK_BYTES, BLOCK_ROWS, Block},
		},
		typed::SuffixBytes,
	},
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use super::{pop_due, put_rows};
use crate::transaction::{
	FlowTransaction, deferred::DeferredTransaction, operator_queue::OperatorQueueExtension, scope::scoped_key,
	substrate::tests::persist, tests::FlowTxn,
};

const OP: OperatorId = OperatorId(11);
const QUEUE: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY;
const SECOND: i64 = 1_000_000_000;
const FULL: u64 = BLOCK_ROWS as u64;
const LARGEST_ROW_BYTES: usize = 32;

fn pool(id: u32) -> Partition {
	let mut bytes = vec![25, 9, 2];
	bytes.extend_from_slice(&(!id).to_be_bytes());
	Partition::from_encoded(&bytes)
}

fn at(second: i64) -> DateTime {
	DateTime::from_nanos((1_000 + second) * SECOND)
}

fn row_in(row: u64, id: u32, due: DateTime) -> BlockRow {
	BlockRow {
		row: RowNumber(row),
		due,
		partition: Some(pool(id)),
		address: RowAddress::Row,
	}
}

fn row(row: u64) -> BlockRow {
	row_in(row, 7, at(0))
}

fn blocks(txn: &mut DeferredTransaction) -> Vec<(DateTime, Block)> {
	let mut found = Vec::new();
	txn.operator_queue_walk(OP, QUEUE, &mut |key, payload| {
		let key = RowTtlEntryKey::from_suffix_bytes(key.as_slice()).unwrap();
		let block = Block::decode(key.due.0, payload).unwrap();
		assert_eq!(block.first_row(), key.first_row.0, "a block must sit under its first row");
		found.push((key.due.0, block));
		true
	});
	for pair in found.windows(2) {
		let ((left_due, left), (right_due, right)) = (&pair[0], &pair[1]);
		assert!(left_due < right_due || left.last_row() < right.first_row(), "blocks of one second overlap");
	}
	for (_, block) in &found {
		assert!(block.len() <= BLOCK_ROWS);
		assert!(block.encode().body().len() < BLOCK_BYTES + LARGEST_ROW_BYTES, "a block grew past its cap");
	}
	found
}

fn numbers(txn: &mut DeferredTransaction) -> Vec<Vec<u64>> {
	blocks(txn).into_iter().map(|(_, block)| block.into_rows().iter().map(|row| row.row.0).collect()).collect()
}

fn after(changes: Vec<Vec<BlockRow>>) -> Vec<Vec<u64>> {
	let engine = TestEngine::new();
	for change in changes {
		let mut txn = engine.flow_txn().deferred();
		put_rows(&mut txn, OP, change).unwrap();
		persist(&engine.inner().operator_state(), &txn.take_pending());
	}
	numbers(&mut engine.flow_txn().deferred())
}

fn one_by_one(rows: impl IntoIterator<Item = u64>) -> Vec<Vec<BlockRow>> {
	rows.into_iter().map(|number| vec![row(number)]).collect()
}

fn span(first: u64, last: u64) -> Vec<u64> {
	(first..=last).collect()
}

#[test]
fn descending_rows_share_one_block() {
	// without joining the next block, every descending row costs a whole queue entry.
	assert_eq!(after(one_by_one([503, 502, 501])), vec![vec![501, 502, 503]]);
}

#[test]
fn a_row_below_a_gap_still_joins_the_next_block() {
	// joining only direct neighbours leaves one entry per row as soon as a filter drops rows.
	assert_eq!(after(one_by_one([503, 502, 400])), vec![vec![400, 502, 503]]);
}

#[test]
fn descending_rows_behind_a_full_block_share_one_block() {
	// a full earlier block must not hide the next one, otherwise each row starts its own.
	let mut changes = vec![(1..=FULL).map(row).collect()];
	changes.extend(one_by_one([9_003, 9_002, 9_001]));
	assert_eq!(after(changes), vec![span(1, FULL), vec![9_001, 9_002, 9_003]]);
}

#[test]
fn a_full_next_block_is_left_alone() {
	// a full block that still takes rows grows without a limit and is rewritten for each of them.
	let mut changes = vec![(5_000..5_000 + FULL).map(row).collect()];
	changes.extend(one_by_one([4_999, 4_998]));
	assert_eq!(after(changes), vec![vec![4_998, 4_999], span(5_000, 4_999 + FULL)]);
}

#[test]
fn a_batch_below_a_stored_batch_keeps_every_row_once() {
	// joining row by row splits blocks on the way, a wrong split loses rows or holds them twice.
	for (upper, lower) in [(500, 400), (600, 400)] {
		let changes = vec![(upper..upper + 100).map(row).collect(), (lower..lower + 100).map(row).collect()];
		let blocks = after(changes);
		let expected: Vec<u64> = (lower..lower + 100).chain(upper..upper + 100).collect();
		assert_eq!(blocks.concat(), expected);
		assert!(blocks.len() <= 3, "200 rows must not need {} blocks", blocks.len());
	}
}

#[test]
fn a_row_between_two_rows_of_a_block_goes_inside_it() {
	// a row that starts a block of its own here overlaps the block around it.
	assert_eq!(after(one_by_one([10, 20, 15])), vec![vec![10, 15, 20]]);
}

#[test]
fn rows_of_different_seconds_never_share_a_block() {
	// a block has one second, a row from another one would expire at the wrong time.
	assert_eq!(after(vec![vec![row_in(502, 7, at(1))], vec![row(501)]]), vec![vec![501], vec![502]]);
}

#[test]
fn rows_of_different_partitions_share_a_block_and_keep_their_own() {
	// a row handed to its neighbour's partition is deleted under the wrong key.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	for (number, id) in [(503, 7), (502, 8), (501, 7)] {
		put_rows(&mut txn, OP, vec![row_in(number, id, at(0))]).unwrap();
	}
	assert_eq!(numbers(&mut txn), vec![vec![501, 502, 503]]);
	let due = pop_due(&mut txn, OP, at(0), usize::MAX).unwrap();
	assert_eq!(due.rows, vec![row_in(501, 7, at(0)), row_in(502, 8, at(0)), row_in(503, 7, at(0))]);
}

#[test]
fn a_row_that_changes_partition_is_held_once_and_empties_the_old_one() {
	// two entries for one row keep the old partition registered until the stale entry expires.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	put_rows(&mut txn, OP, vec![row_in(502, 8, at(0)), row_in(503, 7, at(0))]).unwrap();
	assert_eq!(put_rows(&mut txn, OP, vec![row_in(503, 9, at(0))]).unwrap(), vec![pool(7)]);
	assert!(!txn.operator_queue_holds(OP, QUEUE, &pool(7)));
	assert!(txn.operator_queue_holds(OP, QUEUE, &pool(9)));
	let due = pop_due(&mut txn, OP, at(0), usize::MAX).unwrap();
	assert_eq!(due.rows, vec![row_in(502, 8, at(0)), row_in(503, 9, at(0))]);
}

#[test]
fn a_partition_written_and_left_within_one_change_is_reported() {
	// it was never counted, but its registry row was written and must be cleaned up too.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let left = put_rows(&mut txn, OP, vec![row_in(1, 7, at(0)), row_in(1, 9, at(0))]).unwrap();
	assert_eq!(left, vec![pool(7)]);
	assert!(!txn.operator_queue_holds(OP, QUEUE, &pool(7)));
}

#[test]
fn a_dropped_transaction_leaves_the_joined_block_as_it_was() {
	// a join moves the block to a new key, a cancelled one must not lose the rows under the old key.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	put_rows(&mut txn, OP, vec![row(503)]).unwrap();
	persist(&engine.inner().operator_state(), &txn.take_pending());

	let mut cancelled = engine.flow_txn().deferred();
	put_rows(&mut cancelled, OP, vec![row(502)]).unwrap();
	assert_eq!(numbers(&mut cancelled), vec![vec![502, 503]]);
	drop(cancelled);

	assert_eq!(numbers(&mut engine.flow_txn().deferred()), vec![vec![503]]);
}

#[test]
fn an_unchanged_block_is_not_written_again() {
	// a row that starts a new block must not log the full block before it.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	put_rows(&mut txn, OP, (1..=FULL).map(row).collect()).unwrap();
	persist(&engine.inner().operator_state(), &txn.take_pending());

	let mut txn = engine.flow_txn().deferred();
	put_rows(&mut txn, OP, vec![row(FULL + 1)]).unwrap();
	let next = RowTtlEntryKey {
		due: Asc(at(0)),
		first_row: Asc(RowNumber(FULL + 1)),
	};
	let written: Vec<EncodedKey> = txn.pending().state_sorted().map(|(key, _)| key.clone()).collect();
	assert_eq!(written, vec![scoped_key(OP, &GroupStateKey::root(QUEUE, next.to_suffix_bytes()))]);
}

#[test]
fn a_pop_stops_near_its_limit_and_names_the_next_due() {
	// without a limit one timer deletes a whole window at once, without the next due the rest never fires.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	put_rows(&mut txn, OP, (0..3 * FULL).map(row).collect()).unwrap();
	put_rows(&mut txn, OP, vec![row_in(9, 7, at(60))]).unwrap();

	let first = pop_due(&mut txn, OP, at(0), BLOCK_ROWS).unwrap();
	assert!((BLOCK_ROWS..2 * BLOCK_ROWS).contains(&first.rows.len()), "{} rows", first.rows.len());
	assert_eq!(first.next, Some(at(0)));
	let rest = pop_due(&mut txn, OP, at(0), usize::MAX).unwrap();
	assert_eq!(first.rows.len() + rest.rows.len(), 3 * BLOCK_ROWS);
	assert_eq!(rest.next, Some(at(60)));
	assert_eq!(pop_due(&mut txn, OP, at(60), usize::MAX).unwrap().next, None);
}

#[test]
fn a_pop_mid_second_puts_the_later_rows_of_that_second_back() {
	// rows must never expire before their exact due, even when their block's second has started.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let early = DateTime::from_nanos(at(0).to_nanos() + 100);
	let late = DateTime::from_nanos(at(0).to_nanos() + 900);
	put_rows(&mut txn, OP, vec![row_in(1, 7, late), row_in(2, 8, early)]).unwrap();

	let due = pop_due(&mut txn, OP, early, usize::MAX).unwrap();
	assert_eq!((due.rows, due.next), (vec![row_in(2, 8, early)], Some(late)));
	assert!(txn.operator_queue_holds(OP, QUEUE, &pool(7)));
	assert!(!txn.operator_queue_holds(OP, QUEUE, &pool(8)));
	assert_eq!(pop_due(&mut txn, OP, late, usize::MAX).unwrap().rows, vec![row_in(1, 7, late)]);
}

#[test]
fn random_changes_and_pops_match_a_plain_map() {
	// any row lost, doubled or put under the wrong partition shows up as a difference to the map.
	let engine = TestEngine::new();
	let mut model: BTreeMap<(DateTime, u64), BlockRow> = BTreeMap::new();
	let mut seed = 88_172_645_463_325_252u64;
	let mut next = |limit: u64| {
		seed ^= seed << 13;
		seed ^= seed >> 7;
		seed ^= seed << 17;
		seed % limit
	};
	for step in 0..300 {
		let mut txn = engine.flow_txn().deferred();
		let rows: Vec<BlockRow> = (0..=next(40))
			.map(|_| {
				row_in(
					next(400),
					next(12) as u32,
					DateTime::from_nanos(at(next(4) as i64).to_nanos() + next(3) as i64),
				)
			})
			.collect();
		for row in &rows {
			let second = at((row.due.to_nanos() - at(0).to_nanos()) / SECOND);
			model.insert((second, row.row.0), row.clone());
		}
		put_rows(&mut txn, OP, rows).unwrap();
		if step % 20 == 19 {
			let line = DateTime::from_nanos(at(next(4) as i64).to_nanos() + 1);
			let mut due = pop_due(&mut txn, OP, line, usize::MAX).unwrap().rows;
			due.sort_by_key(|row| (row.due, row.row));
			let mut expected: Vec<BlockRow> =
				model.values().filter(|row| row.due <= line).cloned().collect();
			expected.sort_by_key(|row| (row.due, row.row));
			model.retain(|_, row| row.due > line);
			assert_eq!(due, expected, "step {step}");
		}
		let held: Vec<BlockRow> =
			blocks(&mut txn).into_iter().flat_map(|(_, block)| block.into_rows()).collect();
		assert_eq!(held, model.values().cloned().collect::<Vec<_>>(), "step {step}");
		for id in 0..12 {
			let expected = model.values().any(|row| row.partition == Some(pool(id)));
			assert_eq!(txn.operator_queue_holds(OP, QUEUE, &pool(id)), expected, "step {step} pool {id}");
		}
		persist(&engine.inner().operator_state(), &txn.take_pending());
	}
}
