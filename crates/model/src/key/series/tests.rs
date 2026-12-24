// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::Bound;

use reifydb_codec::key::encoded::EncodedKey;

use super::{Partition, SeriesPartitionMetadataKey};
use crate::{key::bound::TaggedKeyBoundRange, partition::partition_of_exact_values};

const STORAGE: StorageId = StorageId::Series(SeriesId::persistent(7));

fn in_range(range: &TaggedKeyBoundRange, key: &EncodedKey) -> bool {
	let start = match &range.start {
		Bound::Included(b) => *key >= b.encode(),
		Bound::Excluded(b) => *key > b.encode(),
		Bound::Unbounded => true,
	};
	let end = match &range.end {
		Bound::Included(b) => *key <= b.encode(),
		Bound::Excluded(b) => *key < b.encode(),
		Bound::Unbounded => true,
	};
	start && end
}
use crate::interface::catalog::{
	id::{buffer::SeriesId, object::ViewId},
	storage::StorageId,
};

#[test]
fn test_metadata_key_roundtrip_series() {
	let key = SeriesPartitionMetadataKey {
		storage: StorageId::Series(SeriesId::persistent(7)),
		partition: Partition::from_encoded(&u128::to_be_bytes(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210)),
	};
	assert_eq!(SeriesPartitionMetadataKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn test_metadata_key_roundtrip_view() {
	let key = SeriesPartitionMetadataKey {
		storage: StorageId::View(ViewId(7)),
		partition: Partition::default(),
	};
	assert_eq!(SeriesPartitionMetadataKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn test_metadata_key_separates_a_series_from_a_view_with_the_same_id() {
	assert_ne!(
		SeriesPartitionMetadataKey::encoded(SeriesId::persistent(7), Partition::default()),
		SeriesPartitionMetadataKey::encoded(ViewId(7), Partition::default())
	);
}

#[test]
fn test_metadata_full_scan_covers_every_partition_of_one_series() {
	let range = SeriesPartitionMetadataKey::full_scan(SeriesId::persistent(7));
	for partition in [
		Partition::default(),
		Partition::from_encoded(&[1]),
		Partition::from_encoded(&u128::to_be_bytes(u128::MAX)),
	] {
		let key = SeriesPartitionMetadataKey::encoded(SeriesId::persistent(7), partition.clone());
		assert!(in_range(&range, &key), "partition {:?} must be inside the scan", partition);
	}
	assert!(
		!in_range(&range, &SeriesPartitionMetadataKey::encoded(SeriesId::persistent(8), Partition::default())),
		"another series must fall outside"
	);
}

#[test]
fn test_metadata_key_separates_two_partitions_of_one_series() {
	assert_ne!(
		SeriesPartitionMetadataKey::encoded(SeriesId::persistent(7), Partition::from_encoded(&[1])),
		SeriesPartitionMetadataKey::encoded(SeriesId::persistent(7), Partition::from_encoded(&[2]))
	);
}

use std::ops::RangeBounds;

use super::*;
use crate::key::{KeyRangeCodec, row::RowKeyRange, series::partitioned::PartitionedSeriesRowKeyRange};

#[test]
fn test_encode_decode_without_tag() {
	let key = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(42)),
		variant_tag: None,
		key: 1706745600000,
		sequence: 1,
	};
	let encoded = key.encode();
	let decoded = SeriesRowKey::decode(&encoded).unwrap();
	assert_eq!(decoded.storage, StorageId::Series(SeriesId::persistent(42)));
	assert_eq!(decoded.variant_tag, None);
	assert_eq!(decoded.key, 1706745600000);
	assert_eq!(decoded.sequence, 1);
}

#[test]
fn test_encode_decode_with_tag() {
	let key = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(42)),
		variant_tag: Some(3),
		key: 1706745600000,
		sequence: 5,
	};
	let encoded = key.encode();
	let decoded = SeriesRowKey::decode(&encoded).unwrap();
	assert_eq!(decoded.storage, StorageId::Series(SeriesId::persistent(42)));
	assert_eq!(decoded.variant_tag, Some(3));
	assert_eq!(decoded.key, 1706745600000);
	assert_eq!(decoded.sequence, 5);
}

#[test]
fn row_key_range_a_view_storage_round_trips() {
	let key = SeriesRowKey {
		storage: StorageId::View(ViewId(42)),
		variant_tag: Some(7),
		key: 900,
		sequence: 2,
	};
	let decoded = SeriesRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_full_scan_range_still_names_its_storage() {
	let range = SeriesRowKeyRange::full_scan(StorageId::Series(SeriesId::persistent(42)), None).encode();
	let (start, end) = SeriesRowKeyRange::decode(&range);
	assert_eq!(start, Some(StorageId::Series(SeriesId::persistent(42))));
	assert_eq!(
		end,
		Some(StorageId::Series(SeriesId::persistent(41))),
		"the exclusive end brackets the next series id down"
	);
}

#[test]
fn row_key_range_untagged_full_scan_covers_tagged_rows() {
	let storage = StorageId::Series(SeriesId::persistent(9));
	let range = SeriesRowKeyRange::full_scan(storage, None).encode();
	let untagged = SeriesRowKey {
		storage,
		variant_tag: None,
		key: 500,
		sequence: 0,
	}
	.encode();
	let tagged = SeriesRowKey {
		storage,
		variant_tag: Some(4),
		key: 500,
		sequence: 0,
	}
	.encode();

	assert!(range.contains(&untagged));
	assert!(range.contains(&tagged), "an untagged full scan must still see tagged rows");
}

#[test]
fn row_key_range_scan_range_brackets_the_rows_it_selects() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let range = SeriesRowKeyRange::scan_range(storage, false, None, Some(100), Some(200), None).encode();
	let inside = SeriesRowKey {
		storage,
		variant_tag: None,
		key: 150,
		sequence: 1,
	}
	.encode();
	let below = SeriesRowKey {
		storage,
		variant_tag: None,
		key: 99,
		sequence: 1,
	}
	.encode();
	let above = SeriesRowKey {
		storage,
		variant_tag: None,
		key: 201,
		sequence: 1,
	}
	.encode();

	assert!(range.contains(&inside));
	assert!(!range.contains(&below));
	assert!(!range.contains(&above));
}

#[test]
fn test_row_key_range_never_claims_a_series_range() {
	let range = SeriesRowKeyRange::full_scan(StorageId::Series(SeriesId::persistent(42)), None).encode();
	assert_eq!(RowKeyRange::decode(&range), (None, None));
}

#[test]
fn test_ordering_by_key() {
	let key1 = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(1)),
		variant_tag: None,
		key: 100,
		sequence: 0,
	};
	let key2 = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(1)),
		variant_tag: None,
		key: 200,
		sequence: 0,
	};
	let e1 = key1.encode();
	let e2 = key2.encode();

	assert!(e1 > e2, "key descending ordering not preserved");
}

#[test]
fn test_ordering_by_sequence() {
	let key1 = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(1)),
		variant_tag: None,
		key: 100,
		sequence: 1,
	};
	let key2 = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(1)),
		variant_tag: None,
		key: 100,
		sequence: 2,
	};
	let e1 = key1.encode();
	let e2 = key2.encode();

	assert!(e1 > e2, "sequence descending ordering not preserved");
}

#[test]
fn row_key_range_half_bounded_untagged_range_excludes_tagged_rows() {
	let range = SeriesRowKeyRange::scan_range(
		StorageId::Series(SeriesId::persistent(7)),
		false,
		None,
		Some(100),
		None,
		None,
	)
	.encode();

	let untagged = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(7)),
		variant_tag: None,
		key: 500,
		sequence: 1,
	}
	.encode();
	let tagged = SeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(7)),
		variant_tag: Some(3),
		key: 500,
		sequence: 1,
	}
	.encode();

	assert!(range.contains(&untagged), "an untagged row above the lower bound must stay in range");
	assert!(!range.contains(&tagged), "a tagged row must never leak into an untagged key-bounded range");
}

use reifydb_value::value::{Value, row_number::RowNumber};

use crate::{interface::catalog::id::object::TableId, key::row::partitioned::PartitionedRowKey};

#[allow(clippy::disallowed_methods)]
fn part(v: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(v.to_string())]).unwrap()
}

#[test]
fn test_round_trip_without_tag() {
	let key = PartitionedSeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(3)),
		partition: part("btc"),
		variant_tag: None,
		key: 1_700_000_000,
		sequence: 9,
	};
	let decoded = PartitionedSeriesRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_round_trip_with_tag() {
	let key = PartitionedSeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(3)),
		partition: part("eth"),
		variant_tag: Some(5),
		key: 42,
		sequence: 0,
	};
	let decoded = PartitionedSeriesRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn partitioned_row_key_a_view_storage_round_trips() {
	let key = PartitionedSeriesRowKey {
		storage: StorageId::View(ViewId(11)),
		partition: part("us"),
		variant_tag: Some(1),
		key: 77,
		sequence: 4,
	};
	let decoded = PartitionedSeriesRowKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_storage_of() {
	let key = PartitionedSeriesRowKey::encoded(StorageId::Series(SeriesId::persistent(42)), part("us"), None, 1, 0);
	assert_eq!(PartitionedSeriesRowKey::storage_of(&key), Some(StorageId::Series(SeriesId::persistent(42))));
}

#[test]
fn test_ordering_by_key_is_descending() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let low = PartitionedSeriesRowKey::encoded(storage, part("us"), None, 100, 0);
	let high = PartitionedSeriesRowKey::encoded(storage, part("us"), None, 200, 0);

	assert!(low > high, "key descending ordering not preserved");
}

#[test]
fn partitioned_row_key_untagged_full_scan_covers_tagged_rows() {
	let storage = StorageId::Series(SeriesId::persistent(9));
	let range = PartitionedSeriesRowKeyRange::full_scan(storage).encode();
	let untagged = PartitionedSeriesRowKey::encoded(storage, part("us"), None, 500, 0);
	let tagged = PartitionedSeriesRowKey::encoded(storage, part("us"), Some(4), 500, 0);

	assert!(range.contains(&untagged));
	assert!(range.contains(&tagged), "an untagged full scan must still see tagged rows");
}

#[test]
fn partitioned_row_key_scan_range_brackets_the_rows_it_selects() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let partition = part("us");
	let range = PartitionedSeriesRowKeyRange::scan_range(
		storage,
		partition.clone(),
		false,
		None,
		Some(100),
		Some(200),
		None,
	)
	.encode();
	let inside = PartitionedSeriesRowKey::encoded(storage, partition.clone(), None, 150, 1);
	let below = PartitionedSeriesRowKey::encoded(storage, partition.clone(), None, 99, 1);
	let above = PartitionedSeriesRowKey::encoded(storage, partition, None, 201, 1);

	assert!(range.contains(&inside));
	assert!(!range.contains(&below));
	assert!(!range.contains(&above));
}

#[test]
fn test_scan_range_never_crosses_into_another_partition() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let range =
		PartitionedSeriesRowKeyRange::scan_range(storage, part("us"), false, None, Some(100), Some(200), None)
			.encode();
	let other = PartitionedSeriesRowKey::encoded(storage, part("eu"), None, 150, 1);

	assert!(!range.contains(&other), "an in-bounds key of another partition must stay outside");
}

#[test]
fn test_partition_range_covers_every_key_of_its_partition() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let range = PartitionedSeriesRowKeyRange::partition_range(storage, part("us")).encode();
	let untagged = PartitionedSeriesRowKey::encoded(storage, part("us"), None, 1, 0);
	let tagged = PartitionedSeriesRowKey::encoded(storage, part("us"), Some(9), u64::MAX, u64::MAX);
	let other = PartitionedSeriesRowKey::encoded(storage, part("eu"), None, 1, 0);

	assert!(range.contains(&untagged));
	assert!(range.contains(&tagged));
	assert!(!range.contains(&other));
}

#[test]
fn test_full_scan_range_resumes_across_partitions() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let cursor = TaggedKey::from(PartitionedSeriesRowKey::new(storage, part("us"), None, 200, 0));
	let range = PartitionedSeriesRowKeyRange::full_scan_range(storage, Some(&cursor)).encode();

	assert!(!range.contains(&cursor.encode()));
	assert!(range.contains(&PartitionedSeriesRowKey::encoded(storage, part("us"), None, 100, 0)));
	assert!(
		range.contains(&PartitionedSeriesRowKey::encoded(storage, part("eu"), None, 100, 0))
			|| range.contains(&PartitionedSeriesRowKey::encoded(storage, part("eu"), None, 300, 0)),
		"a resumed object-wide scan must still be able to reach another partition"
	);
}

#[test]
fn test_full_scan_range_without_a_cursor_covers_every_partition() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let range = PartitionedSeriesRowKeyRange::full_scan_range(storage, None).encode();

	assert!(range.contains(&PartitionedSeriesRowKey::encoded(storage, part("us"), None, 1, 0)));
	assert!(range.contains(&PartitionedSeriesRowKey::encoded(storage, part("eu"), Some(3), 9, 9)));
	assert!(!range.contains(&PartitionedSeriesRowKey::encoded(
		StorageId::Series(SeriesId::persistent(2)),
		part("us"),
		None,
		1,
		0
	)));
}

#[test]
fn test_partition_scan_range_resumes_after_the_cursor() {
	let storage = StorageId::Series(SeriesId::persistent(1));
	let partition = part("us");
	let cursor = TaggedKey::from(PartitionedSeriesRowKey::new(storage, partition.clone(), None, 200, 0));
	let range =
		PartitionedSeriesRowKeyRange::partition_scan_range(storage, partition.clone(), Some(&cursor)).encode();
	let next = PartitionedSeriesRowKey::encoded(storage, partition, None, 100, 0);

	assert!(!range.contains(&cursor.encode()));
	assert!(range.contains(&next));
}

#[test]
fn test_the_two_partitioned_kinds_do_not_share_a_keyspace() {
	let series =
		PartitionedSeriesRowKey::encoded(StorageId::Series(SeriesId::persistent(1)), part("us"), Some(2), 7, 9);
	let row = PartitionedRowKey::encoded(StorageId::Table(TableId::persistent(1)), part("us"), RowNumber(9));

	assert_ne!(series.as_slice()[0], row.as_slice()[0]);
	assert!(PartitionedRowKey::decode(&series).is_none());
	assert!(PartitionedSeriesRowKey::decode(&row).is_none());
}

#[test]
fn partitioned_row_key_half_bounded_untagged_range_excludes_tagged_rows() {
	let range = PartitionedSeriesRowKeyRange::scan_range(
		StorageId::Series(SeriesId::persistent(7)),
		part("us"),
		false,
		None,
		Some(100),
		None,
		None,
	)
	.encode();

	let untagged = PartitionedSeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(7)),
		partition: part("us"),
		variant_tag: None,
		key: 500,
		sequence: 1,
	}
	.encode();
	let tagged = PartitionedSeriesRowKey {
		storage: StorageId::Series(SeriesId::persistent(7)),
		partition: part("us"),
		variant_tag: Some(3),
		key: 500,
		sequence: 1,
	}
	.encode();

	assert!(range.contains(&untagged), "an untagged row above the lower bound must stay in range");
	assert!(!range.contains(&tagged), "a tagged row must never leak into an untagged key-bounded range");
}

use super::{SeriesRowKey, StorageSeriesKey};
use crate::key::{
	series::partitioned::{PartitionedSeriesRowKey, StoragePartitionedSeriesKey},
	typed::{BoundedKey, DenseKey},
};

fn series(variant_tag: Option<u8>, key: u64, sequence: u64) -> StorageSeriesKey {
	StorageSeriesKey::new(variant_tag, key, sequence)
}

#[test]
fn storage_key_order_matches_the_encoded_byte_order() {
	let mut keys = [
		series(None, 5, 1),
		series(Some(0), 5, 1),
		series(Some(9), 5, 1),
		series(Some(9), 5, 2),
		series(Some(9), 6, 1),
	];
	let mut encoded: Vec<_> = keys.iter().map(|it| it.with_storage(STORAGE).encode().to_vec()).collect();
	keys.sort();
	encoded.sort();

	let reordered: Vec<_> = keys.iter().map(|it| it.with_storage(STORAGE).encode().to_vec()).collect();
	assert_eq!(reordered, encoded);
}

#[test]
fn a_tagged_row_sorts_before_an_untagged_one() {
	assert!(series(Some(0), 1, 1) < series(None, 1, 1));
	assert!(series(Some(255), 1, 1) < series(Some(0), 1, 1));
}

#[test]
fn low_is_the_first_key_the_encoder_can_produce() {
	let low = <StorageSeriesKey as BoundedKey>::low();
	assert_eq!(low, series(Some(u8::MAX), u64::MAX, u64::MAX));
	for other in [series(None, 0, 0), series(Some(0), 0, 0), series(Some(200), 7, 3)] {
		assert!(low < other, "low must not sort above a real key");
	}
}

#[test]
fn successor_walks_the_sequence_then_the_key_then_the_tag() {
	assert_eq!(series(Some(9), 5, 2).successor(), Some(series(Some(9), 5, 1)));
	assert_eq!(series(Some(9), 5, 0).successor(), Some(series(Some(9), 4, u64::MAX)));
	assert_eq!(series(Some(9), 0, 0).successor(), Some(series(Some(8), u64::MAX, u64::MAX)));
	assert_eq!(series(Some(0), 0, 0).successor(), Some(series(None, u64::MAX, u64::MAX)));
	assert_eq!(series(None, 0, 0).successor(), None);
}

#[test]
fn every_successor_is_the_immediate_next_storage_key() {
	let mut walk = vec![series(Some(1), 1, 1)];
	for _ in 0..4 {
		walk.push(walk.last().unwrap().successor().unwrap());
	}
	assert!(walk.windows(2).all(|pair| pair[0] < pair[1]), "the walk must ascend: {walk:?}");
}

#[test]
fn partitioned_storage_key_order_matches_the_encoded_byte_order() {
	let mut keys = [
		StoragePartitionedSeriesKey::new(Partition::from_encoded(&[2]), None, 5, 1),
		StoragePartitionedSeriesKey::new(Partition::from_encoded(&[2]), Some(3), 5, 1),
		StoragePartitionedSeriesKey::new(Partition::from_encoded(&[1]), Some(3), 5, 1),
		StoragePartitionedSeriesKey::new(Partition::from_encoded(&[2]), Some(3), 5, 2),
	];
	let mut encoded: Vec<_> = keys.iter().map(|it| it.with_storage(STORAGE).encode().to_vec()).collect();
	keys.sort();
	encoded.sort();

	let reordered: Vec<_> = keys.iter().map(|it| it.with_storage(STORAGE).encode().to_vec()).collect();
	assert_eq!(reordered, encoded);
}

#[test]
fn partitioned_successor_carries_into_the_partition() {
	let last_of_partition = StoragePartitionedSeriesKey::new(Partition::from_encoded(&[5]), None, 0, 0);
	assert_eq!(
		last_of_partition.successor(),
		Some(StoragePartitionedSeriesKey::new(
			Partition::from_encoded(&[5, 0]),
			Some(u8::MAX),
			u64::MAX,
			u64::MAX
		))
	);
	assert_eq!(StoragePartitionedSeriesKey::new(Partition::PAST_EVERY_ENCODING, None, 0, 0).successor(), None);
}

#[test]
fn a_storage_key_round_trips_through_its_row_key() {
	let key = SeriesRowKey {
		storage: STORAGE,
		variant_tag: Some(4),
		key: 900,
		sequence: 12,
	};
	assert_eq!(StorageSeriesKey::from(key.clone()).with_storage(STORAGE), key);

	let partitioned = PartitionedSeriesRowKey::new(STORAGE, Partition::from_encoded(&[3]), None, 900, 12);
	assert_eq!(StoragePartitionedSeriesKey::from(partitioned.clone()).with_storage(STORAGE), partitioned);
}
