// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use super::{BLOCK_BYTES, BLOCK_ROWS, Block};
use crate::{
	key::sort_run::SortRun,
	state::row_ttl::address::{BlockRow, RowAddress},
};

const SECOND: i64 = 1_000_000_000;

fn bucket() -> DateTime {
	DateTime::from_nanos(1_000 * SECOND)
}

fn at(offset: i64) -> DateTime {
	DateTime::from_nanos(1_000 * SECOND + offset)
}

fn pool(id: u32) -> Partition {
	let mut bytes = vec![25, 9, 2];
	bytes.extend_from_slice(&(!id).to_be_bytes());
	Partition::from_encoded(&bytes)
}

fn plain(row: u64) -> BlockRow {
	BlockRow {
		row: RowNumber(row),
		due: bucket(),
		partition: None,
		address: RowAddress::Row,
	}
}

fn in_pool(row: u64, id: u32) -> BlockRow {
	BlockRow {
		partition: Some(pool(id)),
		..plain(row)
	}
}

fn block(rows: impl IntoIterator<Item = BlockRow>) -> Block {
	let mut rows = rows.into_iter();
	let mut block = Block::of(bucket(), rows.next().expect("a block holds at least one row"));
	for row in rows {
		block.put(row);
	}
	block
}

fn round_trip(rows: Vec<BlockRow>) {
	let built = block(rows.clone());
	let decoded = Block::decode(bucket(), &built.encode()).unwrap();
	assert_eq!(decoded, built);
	assert_eq!(decoded.into_rows(), rows);
}

#[test]
fn every_kind_of_row_survives_encode_and_decode() {
	// a value lost in the encoding rebuilds a wrong view key, so the row never expires.
	round_trip(vec![plain(7)]);
	round_trip((500..600).map(plain).collect());
	round_trip([1, 5, 9, u64::MAX].map(plain).to_vec());
	round_trip((0..40).map(|row| in_pool(row, row as u32 % 3)).collect());
	round_trip(
		(0..5).map(|row| BlockRow {
			due: at(row as i64 * 1_000 + 7),
			..plain(row)
		})
		.collect(),
	);
	round_trip(
		(0..5).map(|row| BlockRow {
			address: RowAddress::Series(u64::MAX - row),
			..in_pool(row, 1)
		})
		.collect(),
	);
	round_trip(
		(0..5).map(|row| BlockRow {
			address: RowAddress::Sorted(SortRun::new(vec![0; row as usize])),
			..plain(row)
		})
		.collect(),
	);
}

#[test]
fn partitions_of_different_lengths_share_one_block() {
	// none, text and ids differ in length, so a fixed width per row would cut one of them short.
	let text = Partition::from_encoded(&[7; 60]);
	let partitions = [pool(1), text, Partition::from_encoded(&[1]), pool(1)];
	round_trip(
		partitions
			.into_iter()
			.enumerate()
			.map(|(row, partition)| BlockRow {
				partition: Some(partition),
				..plain(row as u64)
			})
			.collect(),
	);
}

#[test]
fn descending_rows_build_the_same_block_as_ascending_rows() {
	// without growing the range at its front, descending rows turn into a list that costs bytes per row.
	let up = block((501..=503).map(plain));
	let down = block((501..=503).rev().map(plain));
	assert_eq!(down, up);
}

#[test]
fn filling_the_last_gap_turns_the_list_back_into_a_range() {
	// a list that stays a list after its gap closed never shrinks again.
	assert_eq!(block([1, 2, 4, 3].map(plain)), block([1, 2, 3, 4].map(plain)));
}

#[test]
fn the_newest_write_of_a_row_wins_and_names_the_partition_it_left() {
	// the old partition must be reported, otherwise an emptied partition stays registered forever.
	let mut held = block([in_pool(1, 7), in_pool(2, 7)]);
	let moved = BlockRow {
		due: at(5),
		address: RowAddress::Row,
		..in_pool(2, 9)
	};
	assert_eq!(held.put(moved.clone()), Some(pool(7)));
	assert_eq!(held.put(moved.clone()), None);
	assert_eq!(held.into_rows(), vec![in_pool(1, 7), moved]);
}

#[test]
fn a_regular_block_is_full_by_rows_and_a_partitioned_one_by_bytes() {
	// a row cap alone lets partitioned blocks grow to kilobytes that every added row rewrites.
	let regular = block((0..BLOCK_ROWS as u64 - 1).map(plain));
	assert!(!regular.is_full());
	assert!(block((0..BLOCK_ROWS as u64).map(plain)).is_full());

	let mut partitioned = Block::of(bucket(), in_pool(0, 0));
	let mut rows = 1;
	while !partitioned.is_full() {
		partitioned.put(in_pool(rows, rows as u32 * 7_919));
		rows += 1;
	}
	assert!(rows < 100, "a block of distinct pools must be full by its bytes, not after {rows} rows");
	assert!(partitioned.encode().body().len() >= BLOCK_BYTES);
}

#[test]
fn a_split_keeps_every_row_once_and_in_order() {
	// a row lost in a split never expires, a row held twice is counted twice.
	let rows: Vec<BlockRow> = (0..80).map(|row| in_pool(row * 3, row as u32 * 7_919)).collect();
	let (left, right) = block(rows.clone()).split();
	let right = right.expect("an oversized block must split");
	assert!(left.last_row() < right.first_row());
	assert!(left.len() > 1 && right.len() > 1);
	let joined: Vec<BlockRow> = left.into_rows().into_iter().chain(right.into_rows()).collect();
	assert_eq!(joined, rows);
}

#[test]
fn a_block_within_both_caps_is_not_split() {
	// splitting small blocks undoes the packing.
	let small = block([1, 2, 3].map(plain));
	assert_eq!(small.clone().split(), (small, None));
}

#[test]
fn a_cut_takes_rows_due_by_the_line_and_keeps_later_ones_of_the_same_second() {
	// rows share a second, not a due time, so a cut by second would expire rows too early.
	let rows: Vec<BlockRow> = [(1, 0), (2, 500), (3, 100)]
		.map(|(row, offset)| BlockRow {
			due: at(offset),
			..plain(row)
		})
		.to_vec();
	let (due, kept) = block(rows.clone()).cut(at(100));
	assert_eq!(due, vec![rows[0].clone(), rows[2].clone()]);
	let kept = kept.expect("row 2 is not due yet");
	assert_eq!(kept.earliest_due(), at(500));
	assert_eq!(kept.into_rows(), vec![rows[1].clone()]);
	assert_eq!(block(rows).cut(at(500)).1, None);
}

#[test]
fn a_payload_tells_its_rows_and_partitions_without_the_bucket() {
	// the store counts from the payload alone, a wrong count reports a partition empty while it holds rows.
	let payload = block([in_pool(1, 7), in_pool(2, 9), in_pool(3, 7)]).encode();
	let mut partitions = Block::partitions_in(&payload);
	partitions.sort();
	let mut expected = vec![(pool(7), 2), (pool(9), 1)];
	expected.sort();
	assert_eq!(partitions, expected);
	assert_eq!(Block::rows_in(&payload), 3);

	let payload = block((0..500).map(plain)).encode();
	assert_eq!(Block::partitions_in(&payload), vec![]);
	assert_eq!(Block::rows_in(&payload), 500);
}

#[test]
fn a_damaged_payload_is_an_error_at_every_length() {
	// a payload cut short must never decode, otherwise rows vanish from the queue without a trace.
	let payload = block((0..9).map(|row| in_pool(row * 2, row as u32))).encode();
	let body = payload.body();
	for len in 0..body.len() {
		assert!(Block::decode(bucket(), &EncodedPodRow::new(&body[..len])).is_err(), "{len} bytes decoded");
	}
	let mut longer = body.to_vec();
	longer.push(0);
	assert!(Block::decode(bucket(), &EncodedPodRow::new(&longer)).is_err(), "a trailing byte decoded");
}

#[test]
fn a_cut_before_every_due_hands_out_nothing() {
	// a timer that fires on the start of a second must never cut rows due later in that second.
	let rows: Vec<BlockRow> = [(1, 100), (2, 600)]
		.map(|(row, offset)| BlockRow {
			due: at(offset),
			..plain(row)
		})
		.to_vec();
	let (due, kept) = block(rows.clone()).cut(bucket());
	assert_eq!(due, vec![]);
	assert_eq!(kept.expect("no row is due").into_rows(), rows);
}

#[test]
fn rows_on_the_first_and_last_nanosecond_of_a_second_keep_their_own_due() {
	// an offset that loses its last nanosecond expires the row early, one second in or before the epoch.
	for second in [1_000, 0, -1_000] {
		let bucket = DateTime::from_nanos(second * SECOND);
		let row = |row, offset| BlockRow {
			due: DateTime::from_nanos(second * SECOND + offset),
			..plain(row)
		};
		let rows = vec![row(1, 0), row(2, SECOND - 1)];
		let mut held = Block::of(bucket, rows[0].clone());
		held.put(rows[1].clone());
		assert_eq!(Block::decode(bucket, &held.encode()).unwrap().into_rows(), rows);
	}
}
