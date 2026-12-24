// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::SeriesId,
			object::{TableId, ViewId},
		},
		storage::StorageId,
	},
	key::{
		row::{RowKey, partitioned::PartitionedRowKey},
		series::{SeriesRowKey, partitioned::PartitionedSeriesRowKey},
	},
};
use reifydb_value::value::partition::Partition;

use super::*;

fn decoded_target(key: &EncodedKey) -> Option<RowTarget> {
	tagged_row_target(&TaggedKey::decode(key)?)
}

#[test]
fn test_row_key_maps_to_its_storage_object() {
	let target = decoded_target(&RowKey::encoded(StorageId::table(TableId::persistent(3)), RowNumber(9)))
		.expect("row target");
	assert_eq!(target.object, ObjectId::Table(TableId::persistent(3)));
	assert_eq!(target.row, RowNumber(9));
}

#[test]
fn test_view_row_key_maps_to_the_view_and_never_to_its_former_backing_table() {
	let target = decoded_target(&RowKey::encoded(StorageId::view(42), RowNumber(1))).expect("row target");
	assert_eq!(target.object, ObjectId::View(ViewId(42)));
}

#[test]
fn test_partitioned_row_key_maps_to_its_storage_object() {
	let key = PartitionedRowKey::encoded(StorageId::view(8), Partition::from_encoded(&[5]), RowNumber(2));
	let target = decoded_target(&key).expect("row target");
	assert_eq!(target.object, ObjectId::View(ViewId(8)));
	assert_eq!(target.row, RowNumber(2));
}

#[test]
fn test_series_row_key_uses_the_sequence_as_row_number_never_the_series_key() {
	let key = SeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(4)),
		variant_tag: None,
		key: 1_000,
		sequence: 7,
	}
	.encode();
	assert!(RowKey::decode(&key).is_none(), "a series row key must no longer decode as a plain row key");
	let target = decoded_target(&key).expect("row target");
	assert_eq!(target.object, ObjectId::Series(SeriesId::persistent(4)));
	assert_eq!(target.row, RowNumber(7));
}

#[test]
fn test_tagged_series_row_key_maps_to_its_series() {
	let key = SeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(9)),
		variant_tag: Some(3),
		key: 1_000,
		sequence: 11,
	}
	.encode();
	let target = decoded_target(&key).expect("row target");
	assert_eq!(target.object, ObjectId::Series(SeriesId::persistent(9)));
	assert_eq!(target.row, RowNumber(11));
}

#[test]
fn test_series_row_key_on_a_view_storage_maps_to_the_view_never_to_a_series() {
	let key = SeriesRowKey {
		storage: StorageId::view(8),
		variant_tag: None,
		key: 1_000,
		sequence: 7,
	}
	.encode();
	let target = decoded_target(&key).expect("row target");
	assert_eq!(target.object, ObjectId::View(ViewId(8)));
	assert_eq!(target.row, RowNumber(7));
}

#[test]
fn test_partitioned_series_row_key_uses_the_sequence_as_row_number() {
	let key = PartitionedSeriesRowKey::encoded(
		StorageId::series(SeriesId::persistent(4)),
		Partition::from_encoded(&[1]),
		None,
		1_000,
		7,
	);
	let target = decoded_target(&key).expect("row target");
	assert_eq!(target.object, ObjectId::Series(SeriesId::persistent(4)));
	assert_eq!(target.row, RowNumber(7));
}

#[test]
fn test_partitioned_series_row_key_on_a_view_storage_maps_to_the_view() {
	let key = PartitionedSeriesRowKey::encoded(StorageId::view(8), Partition::from_encoded(&[1]), Some(2), 5, 3);
	let target = decoded_target(&key).expect("row target");
	assert_eq!(target.object, ObjectId::View(ViewId(8)));
	assert_eq!(target.row, RowNumber(3));
}

#[test]
fn test_catalog_keys_are_skipped() {
	assert!(decoded_target(&EncodedKey::new(b"not a row key")).is_none());
}
