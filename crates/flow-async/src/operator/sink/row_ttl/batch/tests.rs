// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_value::value::row_number::RowNumber;

use super::Batch;

fn view_key(row: u64) -> EncodedKey {
	let mut bytes = vec![0xfc, 0x02];
	bytes.extend_from_slice(&16_437u64.to_be_bytes());
	bytes.extend_from_slice(&(!row).to_be_bytes());
	EncodedKey::new(bytes)
}

fn entry(row: u64, key: &[u8]) -> (RowNumber, EncodedKey) {
	(RowNumber(row), EncodedKey::new(key.to_vec()))
}

fn rows_of(batch: &Batch) -> Vec<(u64, Vec<u8>)> {
	batch.clone().into_rows().into_iter().map(|(row, key)| (row.0, key.as_slice().to_vec())).collect()
}

#[test]
fn a_batch_keeps_one_entry_per_row_and_the_later_key_wins() {
	// A repeated row kept twice is cut once and then misses; the older key points at a row that moved.
	let batch = Batch::new(vec![entry(7, b"old"), entry(3, b"three"), entry(7, b"new")]);

	assert_eq!(rows_of(&batch), vec![(3, b"three".to_vec()), (7, b"new".to_vec())]);
	assert_eq!(batch.into_rows().len(), 2);
}

#[test]
fn the_first_row_is_the_lowest_row_whatever_the_push_order() {
	// The queue key carries first_row, so a batch named by any other row collides with a neighbour batch.
	let batch = Batch::new(vec![entry(9, b"a"), entry(2, b"b"), entry(5, b"c")]);

	assert_eq!(batch.first_row(), RowNumber(2));
}

#[test]
fn a_merge_keeps_every_row_of_both_and_the_newer_key_wins() {
	// A merge that drops the stored rows loses their expiry; one that keeps the old key cuts a row that moved.
	let mut stored = Batch::new(vec![entry(1, b"one"), entry(4, b"four-old")]);
	stored.merge(Batch::new(vec![entry(4, b"four-new"), entry(6, b"six")]));

	assert_eq!(rows_of(&stored), vec![(1, b"one".to_vec()), (4, b"four-new".to_vec()), (6, b"six".to_vec())]);
	assert_eq!(stored.first_row(), RowNumber(1));
}

#[test]
fn a_split_caps_every_part_and_loses_no_row() {
	// A part over the cap breaks the page bound; a lost row is never cut.
	let rows: Vec<_> = (1..=10u64).rev().map(|row| (RowNumber(row), view_key(row))).collect();
	let parts = Batch::new(rows).split(4);

	assert_eq!(parts.iter().map(|part| part.clone().into_rows().len()).collect::<Vec<_>>(), vec![4, 4, 2]);
	assert_eq!(parts.iter().map(|part| part.first_row().0).collect::<Vec<_>>(), vec![1, 5, 9]);
	let all: Vec<u64> =
		parts.into_iter().flat_map(|part| part.into_rows().into_iter().map(|(row, _)| row.0)).collect();
	assert_eq!(all, (1..=10).collect::<Vec<_>>());
}

#[test]
fn a_batch_under_the_cap_splits_into_itself() {
	// Splitting a small batch must not rename it, otherwise its stored key is orphaned.
	let batch = Batch::new(vec![entry(3, b"c"), entry(8, b"h")]);

	assert_eq!(batch.clone().split(4), vec![batch]);
}

#[test]
fn a_batch_reads_back_every_row_and_key_byte_for_byte() {
	// The key is the view row address; one wrong byte cuts a different row or none.
	let batch = Batch::new(vec![
		entry(1, b""),
		entry(2, &[0xff; 40]),
		entry(3, b"shared-prefix-a"),
		entry(4, b"shared-prefix-ab"),
		entry(u64::MAX, b"x"),
		(RowNumber(5), view_key(5)),
	]);

	assert_eq!(Batch::decode(&batch.encode()).unwrap(), batch);
}

#[test]
fn view_keys_of_neighbour_rows_cost_a_fraction_of_their_raw_bytes() {
	// Without front coding a batch costs the raw keys again and batching saves only the queue entries.
	let rows: Vec<_> = (1..=1_024u64).map(|row| (RowNumber(1_000_000 + row), view_key(1_000_000 + row))).collect();
	let raw: usize = rows.iter().map(|(_, key)| key.as_slice().len() + 8).sum();
	let encoded = Batch::new(rows).encode();

	assert!(encoded.body().len() * 4 <= raw, "{} encoded bytes for {raw} raw bytes", encoded.body().len());
}

#[test]
fn a_cut_short_batch_fails_to_decode() {
	// A torn payload read as a shorter batch silently drops rows from expiry.
	let rows: Vec<_> = (1..=8u64).map(|row| (RowNumber(row), view_key(row))).collect();
	let body = Batch::new(rows).encode().body().to_vec();

	for len in 1..body.len() {
		assert!(Batch::decode(&EncodedPodRow::new(&body[..len])).is_err(), "decoded a batch cut at {len}");
	}
}

#[test]
fn a_batch_with_trailing_bytes_fails_to_decode() {
	// Bytes after the last row mean the payload was not written by this codec.
	let mut body = Batch::new(vec![entry(1, b"a")]).encode().body().to_vec();
	body.push(0);

	assert!(Batch::decode(&EncodedPodRow::new(&body)).is_err());
}
