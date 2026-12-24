// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::{RingBufferId, SeriesId},
			object::{TableId, ViewId},
		},
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		row::{
			RowKey, StorageRowKey,
			meta::RowSequenceKey,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{
			SeriesRowKey, SeriesRowKeyRange, StorageSeriesKey,
			partitioned::{
				PartitionedSeriesRowKey, PartitionedSeriesRowKeyRange, StoragePartitionedSeriesKey,
			},
		},
	},
	partition::partition_of_exact_values,
};
use reifydb_value::value::{Value, partition::Partition, row_number::RowNumber};

use super::{EntryKind, EntryLayout, StorageKey, classify_key, classify_range, storage_key};

fn part(v: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(v.to_string())]).unwrap()
}

#[test]
fn storage_key_hands_back_the_identity_it_decoded() {
	let storage = StorageId::Table(TableId::persistent(7));

	let row = RowKey::encoded(storage, RowNumber(5));
	assert_eq!(
		storage_key(&row),
		(
			EntryKind::Source(storage, EntryLayout::Row),
			Some(StorageKey::Table(StorageRowKey::new(RowNumber(5))))
		)
	);

	let partitioned = PartitionedRowKey::encoded(storage, part("us"), RowNumber(5));
	assert_eq!(
		storage_key(&partitioned),
		(
			EntryKind::PartitionedSource(storage, EntryLayout::Row),
			Some(StorageKey::PartitionedTable(StoragePartitionedRowKey::new(part("us"), RowNumber(5))))
		)
	);
}

#[test]
fn storage_key_names_the_storage_a_row_belongs_to() {
	let row = StorageRowKey::new(RowNumber(5));
	for (storage, expected) in [
		(StorageId::table(TableId::persistent(7)), StorageKey::Table(row)),
		(StorageId::ringbuffer(RingBufferId::persistent(7)), StorageKey::RingBuffer(row)),
		(StorageId::queue(7), StorageKey::Queue(row)),
		(StorageId::view(7), StorageKey::View(row)),
	] {
		assert_eq!(storage_key(&RowKey::encoded(storage, RowNumber(5))).1, Some(expected));
	}
}

#[test]
fn a_series_key_carries_its_own_identity_on_a_series_and_on_a_view() {
	let series = StorageSeriesKey::new(None, 5, 1);
	for (storage, expected) in [
		(StorageId::series(SeriesId::persistent(7)), StorageKey::Series(series)),
		(StorageId::view(7), StorageKey::SeriesView(series)),
	] {
		let series = SeriesRowKey {
			storage,
			variant_tag: None,
			key: 5,
			sequence: 1,
		}
		.encode();
		assert_eq!(storage_key(&series), (EntryKind::Source(storage, EntryLayout::Series), Some(expected)));
	}

	let partitioned = StoragePartitionedSeriesKey::new(part("us"), None, 5, 1);
	for (storage, expected) in [
		(StorageId::series(SeriesId::persistent(7)), StorageKey::PartitionedSeries(partitioned.clone())),
		(StorageId::view(7), StorageKey::PartitionedSeriesView(partitioned)),
	] {
		let partitioned = PartitionedSeriesRowKey::encoded(storage, part("us"), None, 5, 1);
		assert_eq!(
			storage_key(&partitioned),
			(EntryKind::PartitionedSource(storage, EntryLayout::Series), Some(expected))
		);
	}
}

#[test]
fn a_view_row_and_a_view_series_row_do_not_share_a_storage_key() {
	let storage = StorageId::view(7);
	let row = storage_key(&RowKey::encoded(storage, RowNumber(5))).1.unwrap();
	let series = storage_key(
		&SeriesRowKey {
			storage,
			variant_tag: None,
			key: 5,
			sequence: 5,
		}
		.encode(),
	)
	.1
	.unwrap();
	assert_ne!(row, series);
}

#[test]
fn a_layout_its_storage_cannot_hold_claims_no_entry_at_all() {
	let storage = StorageId::series(SeriesId::persistent(7));
	assert_eq!(storage_key(&RowKey::encoded(storage, RowNumber(5))), (EntryKind::Multi, None));

	let series_on_a_table = SeriesRowKey {
		storage: StorageId::table(TableId::persistent(7)),
		variant_tag: None,
		key: 5,
		sequence: 1,
	}
	.encode();
	assert_eq!(storage_key(&series_on_a_table), (EntryKind::Multi, None));
}

#[test]
fn a_source_entry_never_holds_a_key_without_an_identity() {
	let series = |storage| {
		SeriesRowKey {
			storage,
			variant_tag: None,
			key: 5,
			sequence: 1,
		}
		.encode()
	};

	for storage in [
		StorageId::table(TableId::persistent(7)),
		StorageId::ringbuffer(RingBufferId::persistent(7)),
		StorageId::queue(7),
		StorageId::view(7),
		StorageId::series(SeriesId::persistent(7)),
	] {
		for key in [
			RowKey::encoded(storage, RowNumber(5)),
			PartitionedRowKey::encoded(storage, part("us"), RowNumber(5)),
			series(storage),
			PartitionedSeriesRowKey::encoded(storage, part("us"), None, 5, 1),
			RowSequenceKey::encoded(storage),
		] {
			let (entry, ident) = storage_key(&key);
			match entry {
				EntryKind::Multi => assert_eq!(ident, None),
				EntryKind::Source(_, _) | EntryKind::PartitionedSource(_, _) => {
					assert!(ident.is_some(), "{entry:?} took a key with no identity")
				}
				EntryKind::VolatileState(_) => panic!("{key:?} is no state of a volatile object"),
			}
		}
	}
}

#[test]
fn an_entry_never_mixes_the_two_layouts() {
	let storage = StorageId::view(7);
	let row = storage_key(&RowKey::encoded(storage, RowNumber(5))).0;
	let series = storage_key(
		&SeriesRowKey {
			storage,
			variant_tag: None,
			key: 5,
			sequence: 1,
		}
		.encode(),
	)
	.0;

	assert_eq!(row, EntryKind::Source(storage, EntryLayout::Row));
	assert_eq!(series, EntryKind::Source(storage, EntryLayout::Series));

	let partitioned_row = storage_key(&PartitionedRowKey::encoded(storage, part("us"), RowNumber(5))).0;
	let partitioned_series = storage_key(&PartitionedSeriesRowKey::encoded(storage, part("us"), None, 5, 1)).0;

	assert_eq!(partitioned_row, EntryKind::PartitionedSource(storage, EntryLayout::Row));
	assert_eq!(partitioned_series, EntryKind::PartitionedSource(storage, EntryLayout::Series));
}

#[test]
fn storage_key_agrees_with_classify_key_on_the_entry() {
	let storage = StorageId::Table(TableId::persistent(7));
	for key in [
		RowKey::encoded(storage, RowNumber(5)),
		PartitionedRowKey::encoded(storage, part("us"), RowNumber(5)),
		RowSequenceKey::encoded(storage),
	] {
		assert_eq!(storage_key(&key).0, classify_key(&key));
	}
}

#[test]
fn an_over_long_row_kind_key_never_passes_as_a_row() {
	let storage = StorageId::view(3);
	let mut over_long = RowKey::encoded(storage, RowNumber(1)).as_slice().to_vec();
	over_long.extend_from_slice(&[0xAA; 8]);
	over_long.extend_from_slice(&99u64.to_be_bytes());

	assert_eq!(storage_key(&EncodedKey::new(over_long)), (EntryKind::Multi, None));
}

#[test]
fn a_sorted_view_key_and_a_sorted_view_scan_range_classify_the_same_way() {
	let storage = StorageId::view(3);

	let mut sorted_view = SortedViewRowKey::storage_start(storage).as_slice().to_vec();
	sorted_view.extend_from_slice(&[0xAA; 8]);
	sorted_view.extend_from_slice(&99u64.to_be_bytes());
	let sorted_view = EncodedKey::new(sorted_view);
	let range = SortedViewRowKey::scan_range(storage, None).encode();
	assert_eq!(classify_key(&sorted_view), EntryKind::Source(storage, EntryLayout::SortedView));
	assert_eq!(classify_range(&range).unwrap_or(EntryKind::Multi), classify_key(&sorted_view));

	let mut partitioned = PartitionedSortedViewRowKey::storage_start(storage).as_slice().to_vec();
	partitioned.extend_from_slice(&[0xBB; 16]);
	partitioned.extend_from_slice(&[0xAA; 8]);
	partitioned.extend_from_slice(&99u64.to_be_bytes());
	let partitioned = EncodedKey::new(partitioned);
	let partitioned_range = PartitionedSortedViewRowKey::scan_range(storage, None).encode();
	assert_eq!(classify_key(&partitioned), EntryKind::PartitionedSource(storage, EntryLayout::SortedView));
	assert_eq!(classify_range(&partitioned_range).unwrap_or(EntryKind::Multi), classify_key(&partitioned));
}

#[test]
fn a_sorted_view_scan_range_never_reaches_the_narrowed_row_bucket() {
	let storage = StorageId::view(3);
	assert_ne!(
		classify_range(&SortedViewRowKey::scan_range(storage, None).encode()),
		Some(EntryKind::Source(storage, EntryLayout::Row))
	);
	assert_ne!(
		classify_range(&PartitionedSortedViewRowKey::scan_range(storage, None).encode()),
		Some(EntryKind::PartitionedSource(storage, EntryLayout::Row))
	);
}

#[test]
fn storage_key_leaves_a_key_it_does_not_own_without_an_identity() {
	assert_eq!(
		storage_key(&RowSequenceKey::encoded(StorageId::Table(TableId::persistent(7)))),
		(EntryKind::Multi, None)
	);
}

#[test]
fn classify_key_partitioned_row_is_partitioned_source() {
	let storage = StorageId::Table(TableId::persistent(7));
	let key = PartitionedRowKey::encoded(storage, part("us"), RowNumber(1));
	assert_eq!(classify_key(&key), EntryKind::PartitionedSource(storage, EntryLayout::Row));
}

#[test]
fn classify_key_partitioned_view_row_is_partitioned_source() {
	let storage = StorageId::view(7);
	let key = PartitionedRowKey::encoded(storage, part("us"), RowNumber(1));
	assert_eq!(classify_key(&key), EntryKind::PartitionedSource(storage, EntryLayout::Row));
	assert_ne!(
		classify_key(&key),
		EntryKind::PartitionedSource(StorageId::table(TableId::persistent(7)), EntryLayout::Row),
		"a view and a table sharing id 7 must not classify to the same entry"
	);
}

#[test]
fn classify_key_row_is_still_source() {
	let storage = StorageId::Table(TableId::persistent(7));
	let key = RowKey::encoded(storage, RowNumber(1));
	assert_eq!(classify_key(&key), EntryKind::Source(storage, EntryLayout::Row));
}

#[test]
fn classify_range_all_partition_forms_are_partitioned_source_for_table_and_view() {
	for storage in [StorageId::Table(TableId::persistent(9)), StorageId::view(9)] {
		let p = part("us");
		let last = TaggedKey::from(PartitionedRowKey::new(storage, p.clone(), RowNumber(5)));
		assert_eq!(
			classify_range(&PartitionedRowKey::partition_range(storage, p.clone()).encode()),
			Some(EntryKind::PartitionedSource(storage, EntryLayout::Row))
		);
		assert_eq!(
			classify_range(&PartitionedRowKey::partition_scan_range(storage, p, Some(&last)).encode()),
			Some(EntryKind::PartitionedSource(storage, EntryLayout::Row))
		);
		assert_eq!(
			classify_range(&PartitionedRowKey::scan_range(storage, None).encode()),
			Some(EntryKind::PartitionedSource(storage, EntryLayout::Row))
		);
		assert_eq!(
			classify_range(&PartitionedRowKey::full_scan(storage).encode()),
			Some(EntryKind::PartitionedSource(storage, EntryLayout::Row))
		);
	}
}

#[test]
fn classify_range_row_range_is_still_source() {
	let storage = StorageId::Table(TableId::persistent(9));
	assert_eq!(
		classify_range(&RowKey::full_scan(storage).encode()),
		Some(EntryKind::Source(storage, EntryLayout::Row))
	);
}

#[test]
fn classify_key_and_classify_range_agree_for_the_series_kinds() {
	let series = StorageId::series(SeriesId::persistent(11));
	let view = StorageId::View(ViewId(11));

	for storage in [series, view] {
		let key = SeriesRowKey {
			storage,
			variant_tag: None,
			key: 5,
			sequence: 1,
		}
		.encode();
		assert_eq!(classify_key(&key), EntryKind::Source(storage, EntryLayout::Series));
		assert_eq!(
			classify_range(&SeriesRowKeyRange::full_scan(storage, None).encode()),
			Some(EntryKind::Source(storage, EntryLayout::Series))
		);

		let partitioned = PartitionedSeriesRowKey::encoded(
			storage,
			partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap(),
			None,
			5,
			1,
		);
		assert_eq!(classify_key(&partitioned), EntryKind::PartitionedSource(storage, EntryLayout::Series));
		assert_eq!(
			classify_range(&PartitionedSeriesRowKeyRange::full_scan(storage).encode()),
			Some(EntryKind::PartitionedSource(storage, EntryLayout::Series))
		);
	}
}
