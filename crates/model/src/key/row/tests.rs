// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::value::{Value, partition::Partition, row_number::RowNumber};

use super::{RowKey, TaggedKey};
use crate::{
	interface::catalog::storage::StorageId,
	key::{
		row::{
			keys::RowKeys,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		sort_run::SortRun,
	},
	partition::partition_of_exact_values,
};

fn assert_bytes_of_the_key_types(storage: StorageId, partition: &Partition, run: &SortRun, row: RowNumber) {
	let keys = RowKeys::new(storage);
	assert_eq!(keys.key(None, None, row), RowKey::encoded(storage, row), "plain, row {row:?}");
	assert_eq!(
		keys.key(None, Some(run), row),
		SortedViewRowKey::new(storage, run.clone(), row).encode(),
		"sorted, row {row:?}"
	);
	assert_eq!(
		keys.key(Some(partition), None, row),
		PartitionedRowKey::encoded(storage, partition.clone(), row),
		"partitioned, row {row:?}"
	);
	assert_eq!(
		keys.key(Some(partition), Some(run), row),
		PartitionedSortedViewRowKey::new(storage, partition.clone(), run.clone(), row).encode(),
		"partitioned and sorted, row {row:?}"
	);
}

#[test]
fn every_kind_of_key_has_the_bytes_of_its_key_type() {
	// Without equal bytes, a row is written under a key no read ever asks for.
	for storage in [StorageId::view(3), StorageId::view(u64::MAX)] {
		for row in [0, 1, u64::MAX] {
			assert_bytes_of_the_key_types(storage, &part("sol"), &SortRun::new([0xAA; 8]), RowNumber(row));
		}
	}
}

#[test]
fn zero_bytes_and_long_parts_keep_the_bytes_of_the_key_type() {
	// A zero byte must be escaped and a key past the inline size must spill, otherwise long or zero parts misfile
	// rows.
	for part in [&[0x00][..], &[0x00, 0xFF, 0x00], &[], &[0x00; 40], &[0x7F; 80]] {
		assert_bytes_of_the_key_types(
			StorageId::view(3),
			&Partition::from_encoded(part),
			&SortRun::new(part),
			RowNumber(7),
		);
	}
}

#[test]
fn a_second_key_carries_nothing_from_the_first() {
	// One writer builds a whole batch, so bytes left from a long key must never reach the next row.
	let storage = StorageId::view(3);
	let keys = RowKeys::new(storage);
	let long = keys.key(Some(&part("sol")), Some(&SortRun::new([0x7F; 80])), RowNumber(1));

	assert_eq!(keys.key(None, None, RowNumber(2)), RowKey::encoded(storage, RowNumber(2)));
	assert_eq!(keys.key(Some(&part("sol")), Some(&SortRun::new([0x7F; 80])), RowNumber(1)), long);
}

#[allow(clippy::disallowed_methods)]
fn part(v: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(v.to_string())]).unwrap()
}

fn sorted_view(storage: StorageId, sort: &[u8], row: RowNumber) -> EncodedKey {
	SortedViewRowKey::new(storage, SortRun::new(sort), row).encode()
}

fn sorted_view_cursor(storage: StorageId, sort: &[u8], row: RowNumber) -> TaggedKey {
	TaggedKey::from(SortedViewRowKey::new(storage, SortRun::new(sort), row))
}

fn partitioned(storage: StorageId, partition: Partition, sort: &[u8], row: RowNumber) -> EncodedKey {
	PartitionedSortedViewRowKey::new(storage, partition, SortRun::new(sort), row).encode()
}

#[test]
fn test_row_comes_from_the_tail_not_the_sort_prefix() {
	let storage = StorageId::view(3);
	let a = sorted_view(storage, &[0xAA; 8], RowNumber(7));
	let b = sorted_view(storage, &[0xBB; 24], RowNumber(9));

	assert_eq!(SortedViewRowKey::row_of(&a), Some(RowNumber(7)));
	assert_eq!(SortedViewRowKey::row_of(&b), Some(RowNumber(9)));
	assert_eq!(SortedViewRowKey::storage_of(&a), Some(storage));
}

#[test]
fn test_row_of_rejects_a_plain_row_key() {
	let plain = RowKey::encoded(StorageId::view(3), RowNumber(7));
	assert_eq!(SortedViewRowKey::row_of(&plain), None);
	assert_eq!(PartitionedSortedViewRowKey::row_of(&plain), None);
}

#[test]
fn test_scan_range_covers_its_storage_and_nothing_else() {
	let storage = StorageId::view(3);
	let range = SortedViewRowKey::scan_range(storage, None).encode();

	assert!(range.contains(&sorted_view(storage, &[0x00; 8], RowNumber(1))));
	assert!(range.contains(&sorted_view(storage, &[0xFF; 8], RowNumber(u64::MAX))));
	assert!(!range.contains(&sorted_view(StorageId::view(4), &[0x00; 8], RowNumber(1))));
}

#[test]
fn test_scan_range_resumes_strictly_after_the_last_key() {
	let storage = StorageId::view(3);
	let last = sorted_view_cursor(storage, &[0x40; 8], RowNumber(5));
	let range = SortedViewRowKey::scan_range(storage, Some(&last)).encode();

	assert!(!range.contains(&last.encode()));
	assert!(range.contains(&sorted_view(storage, &[0x41; 8], RowNumber(1))));
}

#[test]
fn test_sort_prefix_orders_the_keyspace() {
	let storage = StorageId::view(3);
	let early_sort_late_row = sorted_view(storage, &[0x10; 8], RowNumber(999));
	let late_sort_early_row = sorted_view(storage, &[0x20; 8], RowNumber(1));

	assert!(early_sort_late_row < late_sort_early_row);
}

#[test]
fn sorted_view_row_key_partition_range_contains_only_its_partition() {
	let storage = StorageId::view(3);
	let range = PartitionedSortedViewRowKey::partition_range(storage, part("us")).encode();

	assert!(range.contains(&partitioned(storage, part("us"), &[0x10; 8], RowNumber(1))));
	assert!(!range.contains(&partitioned(storage, part("eu"), &[0x10; 8], RowNumber(1))));
}

#[test]
fn test_partitioned_row_comes_from_the_tail() {
	let storage = StorageId::view(3);
	let key = partitioned(storage, part("us"), &[0xAA; 8], RowNumber(42));

	assert_eq!(PartitionedSortedViewRowKey::row_of(&key), Some(RowNumber(42)));
	assert_eq!(PartitionedSortedViewRowKey::storage_of(&key), Some(storage));
	assert_eq!(SortedViewRowKey::row_of(&key), None);
}

use super::StorageRowKey;
use crate::key::typed::{BoundedKey, DenseKey};

#[test]
fn row_key_encode_decode() {
	let key = RowKey {
		storage: StorageId::table(TableId::persistent(0xABCD)),
		row: RowNumber(0x123456789ABCDEF0),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xFC, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21,
		0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = RowKey::decode(&encoded).unwrap();
	assert_eq!(key.storage, StorageId::table(TableId::persistent(0xABCD)));
	assert_eq!(key.row, 0x123456789ABCDEF0);
}

#[test]
fn row_key_encode_decode_view() {
	let key = RowKey {
		storage: StorageId::view(0xABCD),
		row: RowNumber(0x123456789ABCDEF0),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xFC, 0x02, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21,
		0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = RowKey::decode(&encoded).unwrap();
	assert_eq!(key.storage, StorageId::view(0xABCD));
	assert_eq!(key.row, 0x123456789ABCDEF0);
}

#[test]
fn test_order_preserving() {
	let key1 = RowKey {
		storage: StorageId::table(TableId::persistent(1)),
		row: RowNumber(100),
	};
	let key2 = RowKey {
		storage: StorageId::table(TableId::persistent(1)),
		row: RowNumber(200),
	};
	let key3 = RowKey {
		storage: StorageId::table(TableId::persistent(2)),
		row: RowNumber(1),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

#[test]
fn test_row_ident_roundtrip() {
	let key = RowKey {
		storage: StorageId::table(TableId::persistent(7)),
		row: RowNumber(42),
	};

	let ident: StorageRowKey = key.clone().into();
	let restored = ident.with_storage(key.storage);
	assert_eq!(restored, key);
}

#[test]
fn test_row_ident_ordering_matches_the_encoded_key() {
	let storage = StorageId::table(TableId::persistent(1));
	let one = StorageRowKey::new(RowNumber(1));
	let two = StorageRowKey::new(RowNumber(2));

	assert!(two < one);
	assert_eq!(
		two < one,
		RowKey::encoded(storage, RowNumber(2)).as_slice() < RowKey::encoded(storage, RowNumber(1)).as_slice()
	);
}

#[test]
fn test_row_ident_low_is_the_greatest_row() {
	assert_eq!(<StorageRowKey as BoundedKey>::low(), StorageRowKey::new(RowNumber(u64::MAX)));
}

#[test]
fn test_row_ident_successor_is_the_next_key_in_scan_order() {
	let ident = StorageRowKey::new(RowNumber(5));
	let next = ident.successor().unwrap();
	assert_eq!(next, StorageRowKey::new(RowNumber(4)));
	assert!(next > ident);
	assert!(StorageRowKey::new(RowNumber(3)) > next);
}

#[test]
fn test_row_ident_successor_runs_out_at_row_zero() {
	assert_eq!(StorageRowKey::new(RowNumber(0)).successor(), None);
}

use crate::key::row::meta::RowSequenceKey;

#[test]
fn row_sequence_key_encode_decode() {
	let key = RowSequenceKey {
		storage: StorageId::table(TableId::persistent(0xABCD)),
	};
	let encoded = key.encode();
	let expected = vec![0xF7, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = RowSequenceKey::decode(&encoded).unwrap();
	assert_eq!(key.storage, StorageId::table(TableId::persistent(0xABCD)));
}

#[test]
fn row_sequence_key_encode_decode_view() {
	let key = RowSequenceKey {
		storage: StorageId::view(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xF7, 0x02, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = RowSequenceKey::decode(&encoded).unwrap();
	assert_eq!(key.storage, StorageId::view(0xABCD));
}

use reifydb_codec::row::shape::id::RowShapeId;

use crate::{
	interface::catalog::id::{
		buffer::{RingBufferId, SeriesId},
		object::{TableId, ViewId},
	},
	key::row::meta::{RowSettingsKey, RowShapeFieldKey, RowShapeKey},
};

#[test]
fn test_row_settings_key_encoding() {
	let key = RowSettingsKey {
		storage: StorageId::Table(TableId::persistent(42)),
	};

	let encoded = key.encode();
	let decoded = RowSettingsKey::decode(&encoded).unwrap();
	assert_eq!(key, decoded);
}

#[test]
fn test_row_settings_key_roundtrip_view() {
	let key = RowSettingsKey {
		storage: StorageId::View(ViewId(13)),
	};

	let encoded = key.encode();
	let decoded = RowSettingsKey::decode(&encoded).unwrap();
	assert_eq!(key, decoded);
}

#[test]
fn test_row_settings_key_roundtrip_ringbuffer() {
	let key = RowSettingsKey {
		storage: StorageId::RingBuffer(RingBufferId::persistent(99)),
	};

	let encoded = key.encode();
	let decoded = RowSettingsKey::decode(&encoded).unwrap();
	assert_eq!(key, decoded);
}

#[test]
fn test_row_settings_key_roundtrip_series() {
	let key = RowSettingsKey {
		storage: StorageId::Series(SeriesId::persistent(7)),
	};

	let encoded = key.encode();
	let decoded = RowSettingsKey::decode(&encoded).unwrap();
	assert_eq!(key, decoded);
}

#[test]
fn test_shape_key_encode_decode() {
	let key = RowShapeKey {
		id: RowShapeId(0xDEADBEEF),
	};
	let encoded = key.encode();
	let decoded = RowShapeKey::decode(&encoded).unwrap();
	assert_eq!(decoded.id, RowShapeId(0xDEADBEEF));
}

#[test]
fn test_shape_field_key_encode_decode() {
	let key = RowShapeFieldKey {
		shape_id: RowShapeId(0x12345678),
		field_index: 42,
	};
	let encoded = key.encode();
	let decoded = RowShapeFieldKey::decode(&encoded).unwrap();
	assert_eq!(decoded.shape_id, RowShapeId(0x12345678));
	assert_eq!(decoded.field_index, 42);
}

use reifydb_codec::key::serializer::KeySerializer;

use crate::{
	interface::catalog::object::ObjectId,
	key::{
		catalog::KeySerializerCatalogExt,
		row::partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
	},
};

#[test]
fn test_table_roundtrip() {
	let key = PartitionedRowKey {
		storage: StorageId::Table(TableId::persistent(7)),
		partition: part("us"),
		row: RowNumber(42),
	};
	let decoded = PartitionedRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_view_roundtrip() {
	let key = PartitionedRowKey {
		storage: StorageId::View(ViewId(11)),
		partition: part("us"),
		row: RowNumber(42),
	};
	let decoded = PartitionedRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_storage_of() {
	let key = PartitionedRowKey::encoded(StorageId::Table(TableId::persistent(42)), part("us"), RowNumber(1));
	assert_eq!(PartitionedRowKey::storage_of(&key), Some(StorageId::Table(TableId::persistent(42))));
}

#[test]
fn test_storage_of_rejects_a_rowless_object() {
	let mut serializer = KeySerializer::with_capacity(10);
	serializer.extend_u8(PartitionedRowKey::TAG as u8).extend_object_id(ObjectId::vtable(42));
	assert_eq!(PartitionedRowKey::storage_of(&serializer.to_encoded_key()), None);
}

#[test]
fn test_partition_rows_cluster_together() {
	let storage = StorageId::Table(TableId::persistent(1));
	let us_a = PartitionedRowKey::encoded(storage, part("us"), RowNumber(1));
	let us_b = PartitionedRowKey::encoded(storage, part("us"), RowNumber(2));
	let eu = PartitionedRowKey::encoded(storage, part("eu"), RowNumber(1));

	let mut keys = [us_a.clone(), us_b.clone(), eu.clone()];
	keys.sort();
	let us_indexes: Vec<usize> =
		keys.iter().enumerate().filter(|(_, k)| **k == us_a || **k == us_b).map(|(i, _)| i).collect();
	assert_eq!(us_indexes[1] - us_indexes[0], 1, "us partition rows must be contiguous");
}

#[test]
fn partitioned_row_key_partition_range_contains_only_its_partition() {
	let storage = StorageId::Table(TableId::persistent(1));
	let range = PartitionedRowKey::partition_range(storage, part("us")).encode();
	let us = PartitionedRowKey::encoded(storage, part("us"), RowNumber(500));
	let eu = PartitionedRowKey::encoded(storage, part("eu"), RowNumber(1));
	assert!(range.contains(&us), "us row must be inside the us partition range");
	assert!(!range.contains(&eu), "eu row must be outside the us partition range");
}

#[test]
fn test_partitioned_row_ident_keeps_every_partition_byte() {
	// the long partition must cross the inline size, otherwise only the short form is covered
	let short = Partition::from_encoded(&u128::to_be_bytes(0x1122334455667788_99AABBCCDDEEFF00));
	let long = Partition::from_encoded(&(0..=40u8).collect::<Vec<u8>>());
	for partition in [short, long] {
		let ident = StoragePartitionedRowKey::new(partition.clone(), RowNumber(1));
		assert_eq!(ident.partition(), partition);

		let storage = StorageId::Table(TableId::persistent(7));
		let encoded = PartitionedRowKey::encoded(storage, ident.partition(), ident.row());
		let decoded = PartitionedRowKey::decode(&encoded).unwrap();
		assert_eq!(decoded.partition, partition, "the partition must survive the encoded key byte for byte");
		assert_eq!(StoragePartitionedRowKey::from(decoded), ident);
	}
}

#[test]
fn test_partitioned_row_ident_ordering_matches_field_order() {
	let lower_partition = StoragePartitionedRowKey::new(Partition::from_encoded(&[1]), RowNumber(999));
	let higher_partition = StoragePartitionedRowKey::new(Partition::from_encoded(&[2]), RowNumber(1));
	let same_partition_lower_row = StoragePartitionedRowKey::new(Partition::from_encoded(&[2]), RowNumber(1));
	let same_partition_higher_row = StoragePartitionedRowKey::new(Partition::from_encoded(&[2]), RowNumber(2));

	assert!(lower_partition < higher_partition);
	assert!(same_partition_higher_row < same_partition_lower_row);
}

#[test]
fn test_partitioned_row_ident_successor_carries_into_the_partition() {
	let last_row = StoragePartitionedRowKey::new(Partition::from_encoded(&[5]), RowNumber(0));
	let next = last_row.successor().unwrap();

	assert_eq!(next, StoragePartitionedRowKey::new(Partition::from_encoded(&[5, 0]), RowNumber(u64::MAX)));
	assert!(next > last_row);
}

#[test]
fn test_partitioned_row_ident_low_is_the_empty_partition_and_the_greatest_row() {
	assert_eq!(
		<StoragePartitionedRowKey as BoundedKey>::low(),
		StoragePartitionedRowKey::new(Partition::EMPTY, RowNumber(u64::MAX))
	);
}

#[test]
fn test_decode_rejects_trailing_bytes() {
	let exact = RowKey::encoded(StorageId::table(TableId::persistent(7)), RowNumber(42));
	assert_eq!(exact.as_slice().len(), 18);
	assert_eq!(
		RowKey::decode(&exact),
		Some(RowKey {
			storage: StorageId::table(TableId::persistent(7)),
			row: RowNumber(42)
		})
	);

	let mut longer = exact.as_slice().to_vec();
	longer.push(0x00);
	assert_eq!(RowKey::decode(&EncodedKey::new(longer)), None);
}

#[test]
fn test_decode_rejects_a_longer_key_that_shares_the_kind_byte() {
	let mut sorted_view = RowKey::encoded(StorageId::view(3), RowNumber(1)).as_slice().to_vec();
	sorted_view.extend_from_slice(&[0xAA; 8]);
	sorted_view.extend_from_slice(&99u64.to_be_bytes());

	assert_eq!(RowKey::decode(&EncodedKey::new(sorted_view)), None);
}

fn run(bytes: &[u8]) -> SortRun {
	SortRun::new(bytes)
}

#[test]
fn test_a_run_round_trips_through_the_terminator() {
	let key = SortedViewRowKey::new(StorageId::view(3), run(&[0x10, 0x00, 0xff, 0x00]), RowNumber(42));
	let decoded = SortedViewRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
	assert_eq!(decoded.run.as_slice(), &[0x10, 0x00, 0xff, 0x00]);
}

#[test]
fn test_an_empty_run_round_trips() {
	let key = SortedViewRowKey::new(StorageId::view(3), run(&[]), RowNumber(1));
	assert_eq!(SortedViewRowKey::decode(&key.encode()), Some(key));
}

#[test]
fn test_a_partitioned_run_round_trips() {
	let key = PartitionedSortedViewRowKey::new(
		StorageId::view(3),
		Partition::from_encoded(&u128::to_be_bytes(0x1122334455667788_99AABBCCDDEEFF00)),
		run(&[0x00, 0x00, 0x01]),
		RowNumber(7),
	);
	assert_eq!(PartitionedSortedViewRowKey::decode(&key.encode()), Some(key));
}

#[test]
fn test_decode_refuses_the_other_kind_and_trailing_bytes() {
	let partitioned = PartitionedSortedViewRowKey::new(
		StorageId::view(3),
		Partition::from_encoded(&[1]),
		run(&[0x10]),
		RowNumber(1),
	)
	.encode();
	assert_eq!(SortedViewRowKey::decode(&partitioned), None);

	let mut longer = SortedViewRowKey::new(StorageId::view(3), run(&[0x10]), RowNumber(1)).encode().to_vec();
	longer.push(0x00);
	assert_eq!(SortedViewRowKey::decode(&EncodedKey::new(longer)), None);
}

#[test]
fn test_ord_matches_the_encoded_byte_order() {
	let mut keys = [
		SortedViewRowKey::new(StorageId::table(TableId::persistent(3)), run(&[0x10]), RowNumber(1)),
		SortedViewRowKey::new(StorageId::view(3), run(&[0x10]), RowNumber(1)),
		SortedViewRowKey::new(StorageId::view(4), run(&[0x10]), RowNumber(1)),
		SortedViewRowKey::new(StorageId::view(3), run(&[0x10]), RowNumber(2)),
		SortedViewRowKey::new(StorageId::view(3), run(&[0x10, 0x00]), RowNumber(0)),
		SortedViewRowKey::new(StorageId::view(3), run(&[0x10, 0x01]), RowNumber(0)),
		SortedViewRowKey::new(StorageId::view(3), run(&[0x00]), RowNumber(0)),
		SortedViewRowKey::new(StorageId::view(3), run(&[]), RowNumber(u64::MAX)),
	];
	keys.sort();

	let encoded: Vec<EncodedKey> = keys.iter().map(|key| key.encode()).collect();
	let mut sorted_bytes = encoded.clone();
	sorted_bytes.sort();
	assert_eq!(encoded, sorted_bytes);
}

#[test]
fn test_partitioned_ord_matches_the_encoded_byte_order() {
	let mut keys = [
		PartitionedSortedViewRowKey::new(
			StorageId::view(3),
			Partition::from_encoded(&[1]),
			run(&[0x10]),
			RowNumber(1),
		),
		PartitionedSortedViewRowKey::new(
			StorageId::view(3),
			Partition::from_encoded(&[2]),
			run(&[0x10]),
			RowNumber(1),
		),
		PartitionedSortedViewRowKey::new(
			StorageId::view(3),
			Partition::from_encoded(&[2]),
			run(&[0x00]),
			RowNumber(1),
		),
		PartitionedSortedViewRowKey::new(
			StorageId::view(3),
			Partition::from_encoded(&[2]),
			run(&[0x10]),
			RowNumber(0),
		),
		PartitionedSortedViewRowKey::new(
			StorageId::view(4),
			Partition::from_encoded(&[2]),
			run(&[0x10]),
			RowNumber(0),
		),
	];
	keys.sort();

	let encoded: Vec<EncodedKey> = keys.iter().map(|key| key.encode()).collect();
	let mut sorted_bytes = encoded.clone();
	sorted_bytes.sort();
	assert_eq!(encoded, sorted_bytes);
}

#[test]
fn test_a_shorter_run_sorts_before_the_run_that_extends_it() {
	let short = SortedViewRowKey::new(StorageId::view(3), run(&[0x10]), RowNumber(u64::MAX));
	let long = SortedViewRowKey::new(StorageId::view(3), run(&[0x10, 0x00]), RowNumber(0));

	assert!(short < long);
	assert!(short.encode() < long.encode());
}

#[test]
fn test_the_helpers_still_read_the_new_layout() {
	let storage = StorageId::view(3);
	let key = SortedViewRowKey::new(storage, run(&[0x00, 0xAA]), RowNumber(9)).encode();
	assert_eq!(SortedViewRowKey::storage_of(&key), Some(storage));
	assert_eq!(SortedViewRowKey::row_of(&key), Some(RowNumber(9)));

	let partitioned = PartitionedSortedViewRowKey::new(
		storage,
		Partition::from_encoded(&[5]),
		run(&[0x00, 0xAA]),
		RowNumber(9),
	)
	.encode();
	assert_eq!(PartitionedSortedViewRowKey::storage_of(&partitioned), Some(storage));
	assert_eq!(PartitionedSortedViewRowKey::row_of(&partitioned), Some(RowNumber(9)));
	assert_eq!(SortedViewRowKey::row_of(&partitioned), None);
}

#[test]
fn a_row_key_keeps_the_durability_through_encode_and_decode() {
	// Without the type byte in the key the store decides durability from a number that cannot hold it.
	for storage in [
		StorageId::Table(TableId::volatile(7)),
		StorageId::RingBuffer(RingBufferId::volatile(7)),
		StorageId::Series(SeriesId::volatile(7)),
		StorageId::Table(TableId::persistent(7)),
	] {
		let plain = RowKey::encoded(storage, RowNumber(1));
		assert_eq!(RowKey::decode(&plain).map(|key| key.storage), Some(storage));

		let split = PartitionedRowKey::encoded(storage, part("a"), RowNumber(1));
		assert_eq!(PartitionedRowKey::storage_of(&split), Some(storage));

		let sorted = sorted_view(storage, &[0xAA; 8], RowNumber(1));
		assert_eq!(SortedViewRowKey::storage_of(&sorted), Some(storage));

		let both = partitioned(storage, part("a"), &[0xAA; 8], RowNumber(1));
		assert_eq!(PartitionedSortedViewRowKey::storage_of(&both), Some(storage));
	}
}

#[test]
fn a_volatile_and_a_persistent_key_of_the_same_number_never_share_bytes() {
	// Without distinct bytes a volatile row and a persistent row of one number overwrite each other.
	let volatile = RowKey::encoded(StorageId::Table(TableId::volatile(7)), RowNumber(1));
	let persistent = RowKey::encoded(StorageId::Table(TableId::persistent(7)), RowNumber(1));
	assert_ne!(volatile, persistent);
}
