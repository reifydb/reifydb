// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow::writer::series::SeriesRowAddress;
use reifydb_model::{
	interface::catalog::{id::object::ViewId, storage::StorageId},
	key::{row::keys::RowKeys, sort_run::SortRun},
	state::row_ttl::address::{BlockRow, RowAddress},
};
use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use super::{AddressKind, KeySource};

const VIEW: StorageId = StorageId::View(ViewId(1));

fn partitions() -> Vec<Option<Partition>> {
	vec![
		None,
		Some(Partition::from_encoded(&[25, 9, 2, 0xff, 0, 0, 0xfe])),
		Some(Partition::from_encoded(&[0; 60])),
	]
}

fn assert_rebuilt(kind: AddressKind, partition: Option<Partition>, row: u64, original: EncodedKey) -> RowAddress {
	let source = KeySource {
		storage: VIEW,
		kind,
		partitioned: partition.is_some(),
	};
	let address = source.address_of(&original).unwrap();
	let rebuilt = source.key(&BlockRow {
		row: RowNumber(row),
		due: DateTime::from_nanos(0),
		partition,
		address: address.clone(),
	});
	assert_eq!(rebuilt, original, "{kind:?} row {row}");
	address
}

#[test]
fn every_table_view_key_is_rebuilt_byte_for_byte() {
	// a key off by one byte finds no row, so the row stays in the view forever.
	let keys = RowKeys::new(VIEW);
	for partition in partitions() {
		for row in [0, 1, u64::MAX] {
			let key = keys.key(partition.as_ref(), None, RowNumber(row));
			assert_eq!(assert_rebuilt(AddressKind::Row, partition.clone(), row, key), RowAddress::Row);
			for run in [SortRun::new([]), SortRun::new([0, 0xff, 0]), SortRun::new([7; 80])] {
				let key = keys.key(partition.as_ref(), Some(&run), RowNumber(row));
				let address = assert_rebuilt(AddressKind::Sorted, partition.clone(), row, key);
				assert_eq!(address, RowAddress::Sorted(run));
			}
		}
	}
}

#[test]
fn every_series_view_key_is_rebuilt_byte_for_byte() {
	// the series key can be a user column, so it must come from the key and never from the row time.
	for partition in partitions() {
		for (row, series) in [(0, 0), (1, u64::MAX), (u64::MAX, 1_700_000_000_000)] {
			let key = SeriesRowAddress {
				storage: VIEW,
				partition: partition.clone(),
				variant_tag: None,
				key: series,
				sequence: row,
			}
			.encoded();
			let address = assert_rebuilt(AddressKind::Series, partition.clone(), row, key);
			assert_eq!(address, RowAddress::Series(series));
		}
	}
}

#[test]
fn a_key_of_another_kind_is_an_error() {
	// a sorted key read as a plain one drops its sort values, so the rebuilt key points nowhere.
	let source = KeySource {
		storage: VIEW,
		kind: AddressKind::Row,
		partitioned: false,
	};
	let sorted = RowKeys::new(VIEW).key(None, Some(&SortRun::new([1])), RowNumber(1));
	assert!(source.address_of(&sorted).is_err());
}
