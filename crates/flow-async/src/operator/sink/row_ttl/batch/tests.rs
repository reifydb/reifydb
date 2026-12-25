// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

use super::Batch;

const BUCKET: i64 = 1_000_000_000_000;
const MILLI: i64 = 1_000_000;

fn view_key(row: u64) -> EncodedKey {
	let mut bytes = vec![0xfc, 0x02];
	bytes.extend_from_slice(&16_437u64.to_be_bytes());
	bytes.extend_from_slice(&(!row).to_be_bytes());
	EncodedKey::new(bytes)
}

fn bucket() -> DateTime {
	DateTime::from_nanos(BUCKET)
}

fn entry(row: u64, key: &[u8]) -> (RowNumber, DateTime, EncodedKey) {
	(RowNumber(row), bucket(), EncodedKey::new(key.to_vec()))
}

fn due_entry(row: u64, millis: i64) -> (RowNumber, DateTime, EncodedKey) {
	(RowNumber(row), DateTime::from_nanos(BUCKET + millis * MILLI), view_key(row))
}

fn rows_of(batch: &Batch) -> Vec<(u64, Vec<u8>)> {
	batch.clone().into_rows().into_iter().map(|(row, _, key)| (row.0, key.as_slice().to_vec())).collect()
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
	let rows: Vec<_> = (1..=10u64).rev().map(|row| (RowNumber(row), bucket(), view_key(row))).collect();
	let parts = Batch::new(rows).split(4);

	assert_eq!(parts.iter().map(|part| part.clone().into_rows().len()).collect::<Vec<_>>(), vec![4, 4, 2]);
	assert_eq!(parts.iter().map(|part| part.first_row().0).collect::<Vec<_>>(), vec![1, 5, 9]);
	let all: Vec<u64> =
		parts.into_iter().flat_map(|part| part.into_rows().into_iter().map(|(row, ..)| row.0)).collect();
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
		(RowNumber(5), bucket(), view_key(5)),
	]);

	assert_eq!(Batch::decode(&batch.encode(bucket()), bucket()).unwrap(), batch);
}

#[test]
fn view_keys_of_neighbour_rows_cost_a_fraction_of_their_raw_bytes() {
	// Without front coding a batch costs the raw keys again and batching saves only the queue entries.
	let rows: Vec<_> =
		(1..=1_024u64).map(|row| (RowNumber(1_000_000 + row), bucket(), view_key(1_000_000 + row))).collect();
	let raw: usize = rows.iter().map(|(_, _, key)| key.as_slice().len() + 8).sum();
	let encoded = Batch::new(rows).encode(bucket());

	assert!(encoded.body().len() * 4 <= raw, "{} encoded bytes for {raw} raw bytes", encoded.body().len());
}

#[test]
fn a_cut_short_batch_fails_to_decode() {
	// A torn payload read as a shorter batch silently drops rows from expiry.
	let rows: Vec<_> = (1..=8u64).map(|row| (RowNumber(row), bucket(), view_key(row))).collect();
	let body = Batch::new(rows).encode(bucket()).body().to_vec();

	for len in 1..body.len() {
		assert!(
			Batch::decode(&EncodedPodRow::new(&body[..len]), bucket()).is_err(),
			"decoded a batch cut at {len}"
		);
	}
}

#[test]
fn a_batch_with_trailing_bytes_fails_to_decode() {
	// Bytes after the last row mean the payload was not written by this codec.
	let mut body = Batch::new(vec![entry(1, b"a")]).encode(bucket()).body().to_vec();
	body.push(0);

	assert!(Batch::decode(&EncodedPodRow::new(&body), bucket()).is_err());
}

fn dues_of(batch: &Batch) -> Vec<(u64, i64)> {
	batch.clone().into_rows().into_iter().map(|(row, due, _)| (row.0, (due.to_nanos() - BUCKET) / MILLI)).collect()
}

#[test]
fn a_batch_reads_back_the_due_of_every_row() {
	// A due that drifts in the codec cuts its row early or late; 999 is the last offset a second holds.
	let batch = Batch::new(vec![due_entry(1, 0), due_entry(2, 999), due_entry(3, 500), due_entry(4, 1)]);

	let decoded = Batch::decode(&batch.encode(bucket()), bucket()).unwrap();
	assert_eq!(dues_of(&decoded), vec![(1, 0), (2, 999), (3, 500), (4, 1)]);
}

#[test]
fn a_repeated_row_keeps_the_later_due() {
	// A row rewritten inside one second must expire at its new time, never at the one it left.
	let batch = Batch::new(vec![due_entry(7, 100), due_entry(7, 800)]);
	assert_eq!(dues_of(&batch), vec![(7, 800)]);

	let mut stored = Batch::new(vec![due_entry(4, 900)]);
	stored.merge(Batch::new(vec![due_entry(4, 200)]));
	assert_eq!(dues_of(&stored), vec![(4, 200)], "the merged in due is the newer one and must win");
}

#[test]
fn a_cut_hands_out_the_rows_due_by_the_line_and_keeps_the_rest() {
	// A cut that hands out a later row expires it early; one that keeps a due row leaves it visible.
	let batch = Batch::new(vec![due_entry(1, 100), due_entry(2, 600), due_entry(3, 300), due_entry(4, 301)]);

	let (due, kept) = batch.cut(DateTime::from_nanos(BUCKET + 300 * MILLI));
	assert_eq!(due.iter().map(|(row, _)| row.0).collect::<Vec<_>>(), vec![1, 3], "a row due at the line is due");
	let kept = kept.expect("two rows are not due yet");
	assert_eq!(dues_of(&kept), vec![(2, 600), (4, 301)]);
	assert_eq!(kept.first_row(), RowNumber(2));
	assert_eq!(kept.earliest_due(), DateTime::from_nanos(BUCKET + 301 * MILLI));
}

#[test]
fn a_cut_past_every_due_keeps_no_batch() {
	// An empty batch put back would be stored under a first row it does not have.
	let batch = Batch::new(vec![due_entry(1, 100), due_entry(2, 600)]);

	let (due, kept) = batch.cut(DateTime::from_nanos(BUCKET + 600 * MILLI));
	assert_eq!(due.len(), 2);
	assert!(kept.is_none());
}

#[test]
fn a_cut_before_every_due_hands_out_nothing() {
	// A timer that fires on the start of a second must never cut rows due later in that second.
	let batch = Batch::new(vec![due_entry(1, 100), due_entry(2, 600)]);

	let (due, kept) = batch.cut(bucket());
	assert!(due.is_empty());
	assert_eq!(dues_of(&kept.expect("no row is due")), vec![(1, 100), (2, 600)]);
}

fn round_trip(rows: Vec<(RowNumber, DateTime, EncodedKey)>, bucket: DateTime) {
	let batch = Batch::new(rows);
	assert_eq!(Batch::decode(&batch.encode(bucket), bucket).unwrap(), batch);
}

#[test]
fn keys_that_repeat_shrink_to_a_prefix_or_share_nothing_read_back_byte_for_byte() {
	// Without an exact shared length a key that equals or shortens its neighbour reads back as the neighbour.
	round_trip(
		vec![
			entry(1, b"same-key"),
			entry(2, b"same-key"),
			entry(3, b"same"),
			entry(4, b""),
			entry(5, b""),
			entry(6, &[0x00]),
			entry(7, &[0xff, 0x00]),
			entry(8, &[0x00, 0xff]),
			entry(9, &[0x80; 200]),
			entry(10, &[0x80; 199]),
		],
		bucket(),
	);
}

#[test]
fn rows_on_the_first_and_last_nanosecond_of_a_second_keep_their_own_due() {
	// Without the full offset range a row due on the last nanosecond reads back in the wrong second.
	let last = DateTime::from_nanos(BUCKET + 999_999_999);
	round_trip(vec![(RowNumber(1), bucket(), view_key(1)), (RowNumber(2), last, view_key(2))], bucket());

	let (due, kept) = Batch::new(vec![(RowNumber(1), bucket(), view_key(1)), (RowNumber(2), last, view_key(2))])
		.cut(DateTime::from_nanos(BUCKET + 999_999_998));
	assert_eq!(
		due.iter().map(|(row, _)| row.0).collect::<Vec<_>>(),
		vec![1],
		"one nanosecond early cuts only row 1"
	);
	let kept: Vec<(u64, DateTime)> =
		kept.unwrap().into_rows().into_iter().map(|(row, due, _)| (row.0, due)).collect();
	assert_eq!(kept, vec![(2, last)], "row 2 keeps its due on the last nanosecond");
}

#[test]
fn a_batch_before_the_epoch_reads_back_the_due_of_every_row() {
	// Without a floored bucket a due before 1970 gets a negative offset and reads back a second off.
	let bucket = DateTime::from_nanos(-5_000_000_000);
	round_trip(
		vec![
			(RowNumber(1), bucket, view_key(1)),
			(RowNumber(2), DateTime::from_nanos(-4_000_000_001), view_key(2)),
		],
		bucket,
	);
}

#[test]
fn an_empty_batch_payload_reads_back_as_no_rows() {
	// Without a clean decode of a zero count an empty payload fails the whole cut instead of handing out nothing.
	let empty = Batch::new(Vec::new());

	let decoded = Batch::decode(&empty.encode(bucket()), bucket()).unwrap();

	assert!(decoded.into_rows().is_empty());
}

#[test]
fn a_shared_key_start_of_any_length_is_stored_once() {
	// A start counted short stores bytes twice, and one counted long reads back a byte of the wrong key.
	for shared in 0..=40usize {
		let start = vec![7u8; shared];
		let first = [start.as_slice(), &[1]].concat();
		let second = [start.as_slice(), &[2, 9]].concat();
		let rows = vec![entry(1, &first), entry(2, &second)];

		assert_eq!(Batch::new(rows.clone()).encode(bucket()).body().len(), 1 + 4 + shared + 1 + 4 + 2);
		round_trip(rows, bucket());
	}
}

#[test]
fn a_row_repeated_many_times_out_of_order_keeps_its_last_entry() {
	// A sort that swaps equal rows would keep an older address, and the row would then never expire.
	let mut rows = Vec::new();
	for pass in 0..50u8 {
		rows.push(entry(2, &[pass]));
		rows.push(entry(1, &[100 + pass]));
	}

	assert_eq!(rows_of(&Batch::new(rows)), vec![(1, vec![149]), (2, vec![49])]);
}
