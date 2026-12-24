// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	interface::catalog::{
		id::{column::ColumnId, object::TableId},
		object::ObjectId,
	},
	key::column::ColumnKey,
};

#[test]
fn column_key_encode_decode() {
	let key = ColumnKey {
		object: ObjectId::table(TableId::persistent(0xABCD)),
		column: ColumnId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xF8, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21,
		0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = ColumnKey::decode(&encoded).unwrap();
	assert_eq!(key.object, 0xABCD);
	assert_eq!(key.column, 0x123456789ABCDEF0);
}

#[test]
fn test_order_preserving() {
	let key1 = ColumnKey {
		object: ObjectId::table(TableId::persistent(1)),
		column: ColumnId(100),
	};
	let key2 = ColumnKey {
		object: ObjectId::table(TableId::persistent(1)),
		column: ColumnId(200),
	};
	let key3 = ColumnKey {
		object: ObjectId::table(TableId::persistent(2)),
		column: ColumnId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use reifydb_codec::key::encoded::EncodedKey;

use super::ColumnSequenceKey;

#[test]
fn column_sequence_key_encode_decode() {
	let key = ColumnSequenceKey {
		object: ObjectId::table(TableId::persistent(0x1234)),
		column: ColumnId(0x5678),
	};
	let encoded = key.encode();

	assert_eq!(encoded[0], 0xF1);

	let decoded = ColumnSequenceKey::decode(&encoded).unwrap();
	assert_eq!(decoded.object, ObjectId::table(TableId::persistent(0x1234)));
	assert_eq!(decoded.column, ColumnId(0x5678));
}

#[test]
fn test_decode_invalid_version() {
	let mut encoded = vec![0xFF];
	encoded.push(0x0E);
	encoded.extend(&[0; 16]);

	let decoded = ColumnSequenceKey::decode(&EncodedKey::new(encoded));
	assert!(decoded.is_none());
}

#[test]
fn test_decode_invalid_kind() {
	let mut encoded = vec![0x01];
	encoded.push(0xFF);
	encoded.extend(&[0; 16]);

	let decoded = ColumnSequenceKey::decode(&EncodedKey::new(encoded));
	assert!(decoded.is_none());
}

#[test]
fn test_decode_invalid_length() {
	let encoded = vec![0x01, 0x0E];
	let decoded = ColumnSequenceKey::decode(&EncodedKey::new(encoded));
	assert!(decoded.is_none());
}

use std::ops::Bound;

use super::*;

fn contains(range: &TaggedKeyBoundRange, key: &EncodedKey) -> bool {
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

#[test]
fn a_block_key_reports_its_own_kind_from_its_first_byte() {
	assert_eq!(KeyTag::of(ColumnBlockKey::encoded(ColumnBlockId(1))), Some(KeyTag::ColumnBlock));
	assert_eq!(
		KeyTag::of(SeriesColumnBlockKey::encoded(
			SeriesId::persistent(1),
			Partition::from_encoded(&[3]),
			ColumnBlockId(2)
		)),
		Some(KeyTag::SeriesColumnBlock)
	);
}

#[test]
fn test_column_block_key_encode_decode() {
	let key = ColumnBlockKey {
		block: ColumnBlockId(0x1234),
	};
	let encoded = key.encode();
	let decoded = ColumnBlockKey::decode(&encoded).unwrap();
	assert_eq!(decoded.block, key.block);
}

#[test]
fn test_column_block_key_full_scan() {
	let range = ColumnBlockKey::full_scan();
	assert!(matches!(range.start, Bound::Included(_) | Bound::Excluded(_)));
	assert!(matches!(range.end, Bound::Included(_) | Bound::Excluded(_)));
}

#[test]
fn test_series_column_block_key_encode_decode() {
	let key = SeriesColumnBlockKey {
		series: SeriesId::persistent(42),
		partition: Partition::from_encoded(&u128::to_be_bytes(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210)),
		block: ColumnBlockId(99),
	};
	let encoded = key.encode();
	let decoded = SeriesColumnBlockKey::decode(&encoded).unwrap();
	assert_eq!(decoded.series, key.series);
	assert_eq!(decoded.partition, key.partition);
	assert_eq!(decoded.block, key.block);
}

#[test]
fn test_series_column_block_partition_scan_excludes_other_partitions() {
	let range = SeriesColumnBlockKey::partition_scan(SeriesId::persistent(42), &Partition::from_encoded(&[7]));
	let inside = SeriesColumnBlockKey::encoded(
		SeriesId::persistent(42),
		Partition::from_encoded(&[7]),
		ColumnBlockId(1),
	);
	let other_partition = SeriesColumnBlockKey::encoded(
		SeriesId::persistent(42),
		Partition::from_encoded(&[8]),
		ColumnBlockId(1),
	);
	let other_series = SeriesColumnBlockKey::encoded(
		SeriesId::persistent(43),
		Partition::from_encoded(&[7]),
		ColumnBlockId(1),
	);

	assert!(contains(&range, &inside), "the scanned partition must be inside its own range");
	assert!(!contains(&range, &other_partition), "a different partition must fall outside");
	assert!(!contains(&range, &other_series), "a different series must fall outside");
}

#[test]
fn test_series_column_block_full_scan_spans_every_partition() {
	let range = SeriesColumnBlockKey::full_scan(SeriesId::persistent(42));
	for partition in [
		Partition::from_encoded(&[0]),
		Partition::from_encoded(&[7]),
		Partition::from_encoded(&u128::to_be_bytes(u128::MAX)),
	] {
		let key = SeriesColumnBlockKey::encoded(SeriesId::persistent(42), partition.clone(), ColumnBlockId(1));
		assert!(contains(&range, &key), "partition {:?} must be inside the full scan", partition);
	}
	let other_series = SeriesColumnBlockKey::encoded(
		SeriesId::persistent(43),
		Partition::from_encoded(&[7]),
		ColumnBlockId(1),
	);
	assert!(!contains(&range, &other_series), "a different series must fall outside");
}

use super::ColumnsKey;

#[test]
fn columns_key_encode_decode() {
	let key = ColumnsKey {
		column: ColumnId(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xF9, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = ColumnsKey::decode(&encoded).unwrap();
	assert_eq!(key.column, 0xABCD);
}
