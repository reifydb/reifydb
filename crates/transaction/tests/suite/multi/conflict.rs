// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_model::{
	interface::catalog::{
		id::{buffer::SeriesId, index::IndexId, object::TableId},
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		catalog::index::IndexEntryKey,
		row::partitioned::PartitionedRowKey,
		series::partitioned::PartitionedSeriesRowKey,
	},
	value::index::encoded::EncodedIndexKey,
};
use reifydb_transaction::multi::conflict::ConflictManager;
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

// IndexEntry appends its tail verbatim, so encoded order still matches the raw string order.
fn make_key(s: &str) -> TaggedKey {
	IndexEntryKey::new(
		ObjectId::Table(TableId::persistent(1)),
		IndexId::primary(1u64),
		EncodedIndexKey::new(s.as_bytes()),
	)
	.into()
}

fn make_range(start: &str, end: &str) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange {
		start: Bound::Included(TaggedKeyBound::Key(make_key(start))),
		end: Bound::Excluded(TaggedKeyBound::Key(make_key(end))),
	}
}

#[test]
fn test_basic_conflict_detection() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	let key = make_key("test");
	cm1.mark_read(&key);
	cm2.mark_write(&key);

	assert!(cm1.has_conflict(&cm2));
	assert!(!cm2.has_conflict(&cm1));
}

#[test]
fn test_write_write_conflict() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	let key = make_key("test");
	cm1.mark_write(&key);
	cm2.mark_write(&key);

	assert!(cm1.has_conflict(&cm2));
	assert!(cm2.has_conflict(&cm1));
}

#[test]
fn test_no_conflict_different_keys() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	cm1.mark_read(&make_key("key1"));
	cm1.mark_write(&make_key("key1"));
	cm2.mark_read(&make_key("key2"));
	cm2.mark_write(&make_key("key2"));

	assert!(!cm1.has_conflict(&cm2));
	assert!(!cm2.has_conflict(&cm1));
}

#[test]
fn test_range_conflict() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	cm1.mark_range(make_range("a", "z"));
	cm2.mark_write(&make_key("m"));

	assert!(cm1.has_conflict(&cm2));
}

#[test]
fn test_deduplication() {
	let mut cm = ConflictManager::new();
	let key = make_key("test");

	cm.mark_read(&key);
	cm.mark_read(&key);
	cm.mark_read(&key);

	assert_eq!(cm.get_read_keys().len(), 1);
}

#[test]
fn test_performance_with_many_keys() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	for i in 0..1000 {
		cm1.mark_read(&make_key(&format!("read_{}", i)));
		cm2.mark_write(&make_key(&format!("write_{}", i)));
	}

	let shared_key = make_key("shared");
	cm1.mark_read(&shared_key);
	cm2.mark_write(&shared_key);

	assert!(cm1.has_conflict(&cm2));
}

#[test]
fn test_iter_functionality() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	cm1.mark_iter();
	cm2.mark_write(&make_key("any_key"));

	assert!(cm1.has_conflict(&cm2));
}

#[test]
fn test_sweep_line_many_ranges_many_keys() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	for i in 0..20 {
		let start = format!("r_{:02}_a", i);
		let end = format!("r_{:02}_z", i);
		cm1.mark_range(make_range(&start, &end));
	}

	for i in 0..100 {
		cm2.mark_write(&make_key(&format!("write_{:04}", i)));
	}
	cm2.mark_write(&make_key("r_10_m"));

	assert!(cm1.has_conflict(&cm2));
}

#[test]
fn test_sweep_line_no_conflict() {
	let mut cm1 = ConflictManager::new();
	let mut cm2 = ConflictManager::new();

	for i in 0..10 {
		let start = format!("r_{:02}_a", i);
		let end = format!("r_{:02}_z", i);
		cm1.mark_range(make_range(&start, &end));
	}

	for i in 0..100 {
		cm2.mark_write(&make_key(&format!("write_{:04}", i)));
	}

	assert!(!cm1.has_conflict(&cm2));
}

#[test]
fn test_writes_only_drops_reads_and_plain_key_writes() {
	let mut cm = ConflictManager::new();
	cm.set_writes_only();

	cm.reserve_writes(10_000);

	let k = make_key("k");
	cm.mark_read(&k);
	cm.mark_write(&k);
	cm.mark_range(make_range("a", "z"));
	cm.mark_iter();

	assert!(cm.get_read_keys().is_empty());
	assert!(cm.get_write_keys().is_empty());
	assert!(!cm.has_range_operations());

	let mut other = ConflictManager::new();
	other.mark_write(&k);
	assert!(!cm.has_conflict(&other));
}

#[test]
fn test_writes_only_keeps_the_partition_of_a_partitioned_table_row() {
	let storage = StorageId::table(TableId::persistent(1));
	let partition = Partition::from_encoded(&[7]);
	let mut writer = ConflictManager::new();
	writer.set_writes_only();
	writer.mark_write(&TaggedKey::PartitionedRow(PartitionedRowKey::new(storage, partition.clone(), RowNumber(1))));

	assert!(writer.get_write_keys().is_empty(), "the row key itself must not be kept");
	assert!(
		writer.get_member_writes().contains(&(storage, partition.clone())),
		"the written partition must be kept"
	);

	let mut reader = ConflictManager::new();
	reader.mark_member_read(storage, partition);
	assert!(reader.has_conflict(&writer), "a reader of that whole partition must conflict");

	let mut other = ConflictManager::new();
	other.mark_member_read(storage, Partition::from_encoded(&[8]));
	assert!(!other.has_conflict(&writer), "a reader of another partition must not conflict");
}

#[test]
fn test_writes_only_keeps_the_partition_of_a_partitioned_series_row() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let partition = Partition::from_encoded(&[7]);
	let mut writer = ConflictManager::new();
	writer.set_writes_only();
	writer.mark_write(&TaggedKey::PartitionedSeriesRow(PartitionedSeriesRowKey {
		storage,
		partition: partition.clone(),
		variant_tag: None,
		key: 1,
		sequence: 1,
	}));

	assert!(writer.get_write_keys().is_empty(), "the row key itself must not be kept");

	let mut reader = ConflictManager::new();
	reader.mark_member_read(storage, partition);
	assert!(reader.has_conflict(&writer), "a reader of that whole partition must conflict");
}
