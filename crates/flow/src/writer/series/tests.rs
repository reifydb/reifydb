// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::buffer::SeriesId;
use reifydb_value::{util::cowvec::CowVec, value::datetime::DateTime};

use super::*;
use crate::txn::{Batch, FlowBatch, FlowGet, Get};

#[derive(Debug, PartialEq, Eq)]
enum Call {
	Set(Vec<EncodedKey>, Vec<EncodedBytes>),
	Remove(Vec<EncodedKey>),
	SetWithPre(Vec<(TaggedKey, EncodedBytes, SetPre)>),
	RemoveWithPre(Vec<(TaggedKey, EncodedBytes)>),
	RemoveTagged(Vec<TaggedKey>),
}

#[derive(Default)]
struct Recording {
	calls: Vec<Call>,
	reads: usize,
}

impl Get for Recording {
	fn get_tagged(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.reads += 1;
		Ok(vec![None; keys.len()])
	}
}

impl Batch for Recording {
	fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		self.calls.push(Call::SetWithPre(entries));
		Ok(())
	}

	fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.calls.push(Call::RemoveWithPre(entries));
		Ok(())
	}

	fn remove_tagged(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		self.calls.push(Call::RemoveTagged(keys));
		Ok(())
	}
}

#[derive(Default)]
struct FlowRecording {
	calls: Vec<Call>,
	reads: usize,
}

impl FlowGet for FlowRecording {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.reads += 1;
		Ok(vec![None; keys.len()])
	}
}

impl FlowBatch for FlowRecording {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.calls.push(Call::Set(keys, rows));
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.calls.push(Call::Remove(keys));
		Ok(())
	}
}

fn address(key: u64) -> SeriesRowAddress {
	SeriesRowAddress {
		storage: StorageId::series(SeriesId::persistent(9)),
		partition: None,
		variant_tag: None,
		key,
		sequence: key,
	}
}

fn tagged(key: u64) -> TaggedKey {
	address(key).tagged()
}

fn encoded(key: u64) -> EncodedKey {
	address(key).encoded()
}

fn bytes(value: u8) -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![value]))
}

fn metadata() -> SeriesPartitionMetadata {
	SeriesPartitionMetadata {
		row_count: 3,
		oldest_key: 10,
		newest_key: 30,
		dirty_from_key: 15,
		dirty_to_key: 16,
		..SeriesPartitionMetadata::new()
	}
}

#[test]
fn a_delete_with_pre_hands_every_pre_image_to_the_transaction_and_returns_them() {
	let mut txn = Recording::default();
	let rows = vec![(tagged(1), bytes(1)), (tagged(2), bytes(2))];
	let written = SeriesWriter::new(&mut txn).delete(rows.clone()).unwrap();
	assert_eq!(txn.calls, vec![Call::RemoveWithPre(rows)]);
	assert_eq!(written.replaced, vec![bytes(1), bytes(2)], "post delete hooks read these pre-images");
	assert_eq!(txn.reads, 0, "the caller owns the committed read, the writer must not read");
}

#[test]
fn an_append_hands_rows_over_with_an_unknown_pre_and_an_update_with_the_callers_pre() {
	let mut txn = Recording::default();
	let mut writer = SeriesWriter::new(&mut txn);
	let appended = writer.append(vec![(tagged(1), bytes(1)), (tagged(2), bytes(2))]).unwrap();
	let updated = writer.update(vec![(tagged(1), bytes(3), SetPre::Present(bytes(1)))]).unwrap();
	assert_eq!(appended.written, vec![bytes(1), bytes(2)], "hooks and the flow diff read the written rows");
	assert_eq!(updated.written, vec![bytes(3)]);
	assert!(appended.replaced.is_empty() && updated.replaced.is_empty());
	assert_eq!(
		txn.calls,
		vec![
			Call::SetWithPre(vec![
				(tagged(1), bytes(1), SetPre::Unknown),
				(tagged(2), bytes(2), SetPre::Unknown),
			]),
			Call::SetWithPre(vec![(tagged(1), bytes(3), SetPre::Present(bytes(1)))]),
		]
	);
	assert_eq!(txn.reads, 0);
}

#[test]
fn the_flow_paths_never_read_and_never_touch_the_pre_image_seam() {
	let mut txn = FlowRecording::default();
	let mut writer = FlowSeriesWriter::new(&mut txn);
	writer.append(vec![encoded(1)], vec![bytes(1)]).unwrap();
	writer.update(vec![encoded(1)], vec![encoded(1)], vec![bytes(2)]).unwrap();
	writer.delete(vec![encoded(1)]).unwrap();
	assert_eq!(txn.reads, 0);
	assert_eq!(
		txn.calls,
		vec![
			Call::Set(vec![encoded(1)], vec![bytes(1)]),
			Call::Set(vec![encoded(1)], vec![bytes(2)]),
			Call::Remove(vec![encoded(1)]),
		]
	);
}

#[test]
fn a_flow_update_applies_each_row_in_order_so_a_later_remove_beats_an_earlier_set() {
	let mut txn = FlowRecording::default();
	FlowSeriesWriter::new(&mut txn)
		.update(vec![encoded(1), encoded(2)], vec![encoded(2), encoded(3)], vec![bytes(12), bytes(23)])
		.unwrap();
	assert_eq!(
		txn.calls,
		vec![
			Call::Remove(vec![encoded(1)]),
			Call::Set(vec![encoded(2)], vec![bytes(12)]),
			Call::Remove(vec![encoded(2)]),
			Call::Set(vec![encoded(3)], vec![bytes(23)]),
		]
	);
}

#[test]
fn a_flow_update_with_mismatched_lengths_fails_and_writes_nothing() {
	for (pre_keys, post_keys, rows) in [
		(vec![encoded(1)], vec![], vec![]),
		(vec![], vec![encoded(1)], vec![]),
		(vec![encoded(1)], vec![encoded(1)], vec![]),
	] {
		let mut txn = FlowRecording::default();
		let error = FlowSeriesWriter::new(&mut txn).update(pre_keys, post_keys, rows).unwrap_err();
		assert_eq!(error.0.code, "INTERNAL_ERROR");
		assert!(txn.calls.is_empty());
	}
}

#[test]
fn the_address_builds_the_same_key_tagged_and_encoded_for_each_form() {
	for partition in [None, Some(Partition::from_encoded(&[5]))] {
		for variant_tag in [None, Some(2)] {
			let address = SeriesRowAddress {
				partition: partition.clone(),
				variant_tag,
				..address(3)
			};
			assert_eq!(address.clone().tagged().encode().as_slice(), address.encoded().as_slice());
		}
	}
}

#[test]
fn a_partition_changes_the_key_kind_so_a_partitioned_row_never_lands_on_the_plain_key() {
	let partitioned = SeriesRowAddress {
		partition: Some(Partition::from_encoded(&[5])),
		..address(3)
	};
	assert!(matches!(partitioned.tagged(), TaggedKey::PartitionedSeriesRow(_)));
	assert!(matches!(address(3).tagged(), TaggedKey::SeriesRow(_)));
}

#[test]
fn an_insert_counts_the_row_widens_the_key_range_and_the_dirty_range() {
	let mut older = metadata();
	apply_series_metadata_after_insert(&mut older, &insert_tally(&[5]), DateTime::default());
	assert_eq!((older.row_count, older.oldest_key, older.newest_key), (4, 5, 30));
	assert_eq!((older.dirty_from_key, older.dirty_to_key), (5, 16));

	let mut newer = metadata();
	apply_series_metadata_after_insert(&mut newer, &insert_tally(&[40]), DateTime::default());
	assert_eq!((newer.row_count, newer.oldest_key, newer.newest_key), (4, 10, 40));
	assert_eq!((newer.dirty_from_key, newer.dirty_to_key), (15, 41));

	let mut inside = metadata();
	apply_series_metadata_after_insert(&mut inside, &insert_tally(&[20]), DateTime::default());
	assert_eq!((inside.row_count, inside.oldest_key, inside.newest_key), (4, 10, 30));
}

#[test]
fn the_first_insert_into_an_empty_partition_sets_both_ends_of_the_key_range() {
	let mut empty = SeriesPartitionMetadata {
		dirty_from_key: u64::MAX,
		..SeriesPartitionMetadata::new()
	};
	apply_series_metadata_after_insert(&mut empty, &insert_tally(&[7]), DateTime::default());
	assert_eq!((empty.row_count, empty.oldest_key, empty.newest_key), (1, 7, 7));
	assert_eq!((empty.dirty_from_key, empty.dirty_to_key), (7, 8));
}

#[test]
fn the_top_key_saturates_its_dirty_end_instead_of_wrapping_to_zero() {
	let mut inserted = metadata();
	apply_series_metadata_after_insert(&mut inserted, &insert_tally(&[u64::MAX]), DateTime::default());
	assert_eq!(inserted.dirty_to_key, u64::MAX);

	let mut tally = SeriesDeleteTally::new();
	tally.record(u64::MAX);
	let mut deleted = metadata();
	apply_series_metadata_after_delete(&mut deleted, &tally);
	assert_eq!(deleted.dirty_to_key, u64::MAX);
}

#[test]
fn a_delete_tally_records_count_and_key_bounds_and_shrinks_the_partition() {
	let mut tally = SeriesDeleteTally::default();
	tally.record(20);
	tally.record(12);
	tally.record(15);
	assert_eq!((tally.count, tally.key_min.key(), tally.key_max.key()), (3, 12, 20));

	let mut shrunk = SeriesPartitionMetadata {
		row_count: 5,
		..metadata()
	};
	apply_series_metadata_after_delete(&mut shrunk, &tally);
	assert_eq!((shrunk.row_count, shrunk.oldest_key, shrunk.newest_key), (2, 10, 30));
	assert_eq!((shrunk.dirty_from_key, shrunk.dirty_to_key), (12, 21));
}

#[test]
fn deleting_the_last_row_resets_the_key_range_and_never_underflows() {
	let mut tally = SeriesDeleteTally::new();
	for key in [10, 20, 30, 40] {
		tally.record(key);
	}
	let mut emptied = metadata();
	apply_series_metadata_after_delete(&mut emptied, &tally);
	assert_eq!((emptied.row_count, emptied.oldest_key, emptied.newest_key), (0, 0, 0));
}

#[test]
fn an_empty_tally_leaves_the_dirty_range_alone() {
	let mut untouched = SeriesPartitionMetadata {
		dirty_from_key: u64::MAX,
		dirty_to_key: 0,
		..metadata()
	};
	apply_series_metadata_after_delete(&mut untouched, &SeriesDeleteTally::new());
	assert_eq!((untouched.row_count, untouched.dirty_from_key, untouched.dirty_to_key), (3, u64::MAX, 0));
}

fn insert_tally(keys: &[u64]) -> SeriesInsertTally {
	let mut tally = SeriesInsertTally::new();
	for &key in keys {
		tally.record(key);
	}
	tally
}

#[test]
fn an_insert_tally_widens_the_newest_metadata_and_never_narrows_it() {
	// Storing the range of the writer alone would hide rows another writer added outside it.
	let mut metadata = SeriesPartitionMetadata::new();
	apply_series_metadata_after_insert(&mut metadata, &insert_tally(&[10, 40]), DateTime::from_millis(5));
	apply_series_metadata_after_insert(&mut metadata, &insert_tally(&[20, 30]), DateTime::from_millis(3));

	assert_eq!(metadata.row_count, 4);
	assert_eq!((metadata.oldest_key, metadata.newest_key), (10, 40));
	assert_eq!((metadata.dirty_from_key, metadata.dirty_to_key), (10, 41));
	assert_eq!(metadata.last_write_at, DateTime::from_millis(5), "a merge never moves the last write back");
}

#[test]
fn an_empty_insert_tally_changes_nothing() {
	// Its key range has no key, writing it would mark the whole series dirty.
	let mut metadata = SeriesPartitionMetadata::new();
	apply_series_metadata_after_insert(&mut metadata, &SeriesInsertTally::new(), DateTime::from_millis(1));

	assert_eq!(metadata, SeriesPartitionMetadata::new());
}
