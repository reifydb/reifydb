// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	key::{
		operator::{
			keyspace::{
				operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
				row_ttl::RowTtlEntryKey,
			},
			state::KeyspaceId,
		},
		typed::direction::Asc,
	},
	state::{
		row_ttl::{
			address::{BlockRow, RowAddress},
			block::Block,
		},
		typed::SuffixBytes,
	},
};
use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use super::PartitionCounts;
use crate::operator::operator_queue::map::OperatorQueue;

const SECOND: i64 = 1_000_000_000;

fn pool(id: u32) -> Partition {
	let mut bytes = vec![25, 9, 2];
	bytes.extend_from_slice(&(!id).to_be_bytes());
	Partition::from_encoded(&bytes)
}

fn at(second: i64) -> DateTime {
	DateTime::from_nanos(second * SECOND)
}

fn payload(second: i64, rows: &[(u64, Partition)]) -> EncodedPodRow {
	let mut rows = rows.iter().map(|(row, partition)| BlockRow {
		row: RowNumber(*row),
		due: at(second),
		partition: Some(partition.clone()),
		address: RowAddress::Row,
	});
	let mut block = Block::of(at(second), rows.next().expect("a block holds at least one row"));
	for row in rows {
		block.put(row);
	}
	block.encode()
}

fn key(second: i64, row: u64) -> Vec<u8> {
	RowTtlEntryKey {
		due: Asc(at(second)),
		first_row: Asc(RowNumber(row)),
	}
	.to_suffix_bytes()
}

fn ttl_queue() -> OperatorQueue {
	let slot = operator_queue_slot(KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).unwrap();
	OperatorQueue::new(&OPERATOR_QUEUES[slot])
}

#[test]
fn a_replaced_block_moves_its_counts_to_the_new_rows() {
	// a push over a stored block must subtract the old rows, otherwise the partition never reads as empty.
	let mut counts = PartitionCounts::default();
	let old = payload(1, &[(1, pool(7)), (2, pool(7)), (3, pool(8))]);
	let new = payload(1, &[(1, pool(7)), (2, pool(9))]);
	counts.replace(None, Some(&old));
	counts.replace(Some(&old), Some(&new));
	assert_eq!([7, 8, 9].map(|id| counts.rows(&pool(id))), [1, 0, 1]);
	counts.replace(Some(&new), None);
	assert_eq!(counts.len(), 0, "a partition at zero must leave no entry behind");
}

#[test]
fn partitions_of_every_shape_are_counted_apart() {
	// a text that ends in the four bytes of an id must never be counted as that id.
	let id = pool(7);
	let text = Partition::from_encoded(&[&[9; 40][..], &id.as_bytes()[3..]].concat());
	let short = Partition::from_encoded(&[1]);
	let two_ids = Partition::from_encoded(&[id.as_bytes(), pool(8).as_bytes()].concat());
	for first in [&id, &text, &short, &two_ids] {
		let mut counts = PartitionCounts::default();
		counts.replace(None, Some(&payload(1, &[(1, first.clone())])));
		counts.replace(
			None,
			Some(&payload(
				2,
				&[(2, id.clone()), (3, text.clone()), (4, short.clone()), (5, two_ids.clone())],
			)),
		);
		assert_eq!(counts.len(), 4);
		for partition in [&id, &text, &short, &two_ids] {
			assert_eq!(counts.rows(partition), 1 + u32::from(partition == first), "{partition:?}");
		}
	}
}

#[test]
fn a_dictionary_partition_costs_less_than_its_full_key() {
	// with the full partition as key the counters alone break the memory limit of the pool views.
	let ids: Vec<(u64, Partition)> = (0..1_000).map(|id| (id, pool(id as u32))).collect();
	let mut counts = PartitionCounts::default();
	for rows in ids.chunks(20) {
		counts.replace(None, Some(&payload(1, rows)));
	}
	assert_eq!(counts.len(), 1_000);
	assert!(counts.memory() < 1_000 * 32, "{} bytes for 1000 ids", counts.memory());
}

#[test]
fn counts_agree_after_a_block_moves_to_a_new_key_in_either_order() {
	// replay applies writes in key order, so the new key can arrive before the old one is deleted.
	let old = payload(1, &[(502, pool(7)), (503, pool(8))]);
	let new = payload(1, &[(501, pool(7)), (502, pool(7)), (503, pool(8))]);
	for delete_first in [true, false] {
		let mut queue = ttl_queue();
		queue.push(&key(1, 502), old.clone());
		if delete_first {
			queue.remove(&key(1, 502));
			queue.push(&key(1, 501), new.clone());
		} else {
			queue.push(&key(1, 501), new.clone());
			queue.remove(&key(1, 502));
		}
		assert!(queue.holds(&pool(7)) && queue.holds(&pool(8)));
		assert_eq!((queue.entries(), queue.rows()), (1, 3));
		queue.remove(&key(1, 501));
		assert!(!queue.holds(&pool(7)) && !queue.holds(&pool(8)));
		assert_eq!((queue.entries(), queue.rows()), (0, 0));
	}
}

#[test]
fn a_snapshot_keeps_its_own_counts() {
	// a transaction counts on its copy, a shared count would leak a cancelled change into the store.
	let mut queue = ttl_queue();
	queue.push(&key(1, 1), payload(1, &[(1, pool(7))]));
	let mut copy = queue.clone();
	copy.remove(&key(1, 1));
	assert!(!copy.holds(&pool(7)));
	assert!(queue.holds(&pool(7)));
}

#[test]
fn neighbour_lookups_stay_inside_the_second_of_the_key() {
	// a block of another second must never take the row, otherwise it expires at the wrong time.
	let mut queue = ttl_queue();
	for (second, row) in [(1, 10), (1, 20), (2, 15)] {
		queue.push(&key(second, row), payload(second, &[(row, pool(7))]));
	}
	let before = |second, row| queue.last_in_lead(&key(second, row)).map(|(key, _)| key.as_slice().to_vec());
	let after = |second, row| queue.first_after(&key(second, row)).map(|(key, _)| key.as_slice().to_vec());

	assert_eq!(before(1, 20), Some(key(1, 20)), "a block that starts at the row is the last one");
	assert_eq!(before(1, 19), Some(key(1, 10)));
	assert_eq!(before(1, 9), None);
	assert_eq!(before(2, 14), None);
	assert_eq!(before(3, 99), None);
	assert_eq!(after(1, 9), Some(key(1, 10)));
	assert_eq!(after(1, 10), Some(key(1, 20)), "the block at the row itself is not after it");
	assert_eq!(after(1, 20), None);
	assert_eq!(after(2, 14), Some(key(2, 15)));
}

#[test]
fn queue_memory_grows_and_returns_to_its_start() {
	// a total that drifts hides the memory this change is meant to save.
	let mut queue = ttl_queue();
	let empty = queue.memory();
	queue.push(&key(1, 1), payload(1, &[(1, pool(7)), (2, pool(8))]));
	assert!(queue.memory() > empty + queue.bytes(), "tree nodes and counters must be part of the estimate");
	queue.remove(&key(1, 1));
	assert_eq!(queue.memory(), empty);
}
