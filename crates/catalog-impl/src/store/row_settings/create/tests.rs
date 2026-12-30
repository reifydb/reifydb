// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::{RingBufferId, SeriesId},
			object::TableId,
		},
		storage::StorageId,
	},
	row::{RowSettings, Ttl},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::duration::Duration;

use super::*;
use crate::CatalogStore;

#[test]
fn test_create_row_settings_for_table() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::Table(TableId::persistent(42));
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_minutes(5).unwrap(),
		}),
	};

	create_row_settings(&mut txn, storage, &settings).unwrap();

	let found = CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), storage)
		.unwrap()
		.expect("row settings should be stored");
	assert_eq!(found, settings);
}

#[test]
fn test_create_row_settings_for_volatile_table() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::Table(TableId::volatile(43));
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_minutes(1).unwrap(),
		}),
	};

	create_row_settings(&mut txn, storage, &settings).unwrap();

	let found = CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), storage)
		.unwrap()
		.expect("row settings should be stored");
	assert_eq!(found, settings);
}

#[test]
fn test_create_row_settings_for_ringbuffer() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::RingBuffer(RingBufferId::persistent(200));
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_hours(1).unwrap(),
		}),
	};

	create_row_settings(&mut txn, storage, &settings).unwrap();

	let found = CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), storage)
		.unwrap()
		.expect("row settings should be stored");
	assert_eq!(found, settings);
}

#[test]
fn test_create_row_settings_for_series() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::Series(SeriesId::persistent(7));
	let settings = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_days(1).unwrap(),
		}),
	};

	create_row_settings(&mut txn, storage, &settings).unwrap();

	let found = CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), storage)
		.unwrap()
		.expect("row settings should be stored");
	assert_eq!(found, settings);
}

#[test]
fn test_create_row_settings_overwrite() {
	let mut txn = create_test_admin_transaction();
	let storage = StorageId::Table(TableId::persistent(42));
	let settings_v1 = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_minutes(5).unwrap(),
		}),
	};
	let settings_v2 = RowSettings {
		ttl: Some(Ttl {
			duration: Duration::from_minutes(10).unwrap(),
		}),
	};

	create_row_settings(&mut txn, storage, &settings_v1).unwrap();
	create_row_settings(&mut txn, storage, &settings_v2).unwrap();

	let found = CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), storage)
		.unwrap()
		.expect("row settings should be stored");
	assert_eq!(found, settings_v2);
}
