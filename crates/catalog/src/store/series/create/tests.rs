// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{common::TimeSource, interface::catalog::series::TimestampPrecision};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::fragment::Fragment;

use super::*;
use crate::{CatalogStore, test_utils::ensure_test_namespace};

fn key() -> SeriesKey {
	SeriesKey::DateTime {
		column: "ts".to_string(),
		precision: TimestampPrecision::Millisecond,
	}
}

#[test]
fn a_series_round_trips_its_populator_independently_of_its_key() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_series(
		&mut txn,
		SeriesToCreate {
			namespace: namespace.id(),
			name: Fragment::internal("prices"),
			columns: vec![],
			tag: None,
			key: key(),
			partition_by: vec![],
			time: TimeSource::Event {
				ts: "recorded_at".to_string(),
			},
			encoding: None,
		},
	)
	.unwrap();

	assert_eq!(created.time.ts(), Some("recorded_at"));

	let loaded = CatalogStore::find_series(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("series must be findable after creation");
	assert_eq!(
		loaded.time,
		TimeSource::Event {
			ts: "recorded_at".to_string()
		}
	);
	assert_eq!(loaded.key, key(), "the series key must survive alongside the populator");
}

#[test]
fn a_bare_series_round_trips_as_processing_despite_a_temporal_key() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_series(
		&mut txn,
		SeriesToCreate {
			namespace: namespace.id(),
			name: Fragment::internal("plain"),
			columns: vec![],
			tag: None,
			key: key(),
			partition_by: vec![],
			time: TimeSource::Processing,
			encoding: None,
		},
	)
	.unwrap();

	assert_eq!(created.time, TimeSource::Processing);
	assert_eq!(created.time.ts(), None, "a temporal key is not a #time declaration");
}

#[test]
fn a_series_round_trips_its_encoding() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);
	let encoding = SeriesEncoding {
		name: "delta".to_string(),
		config: vec![1, 2, 3],
	};

	let created = CatalogStore::create_series(
		&mut txn,
		SeriesToCreate {
			namespace: namespace.id(),
			name: Fragment::internal("encoded"),
			columns: vec![],
			tag: None,
			key: key(),
			partition_by: vec![],
			time: TimeSource::Processing,
			encoding: Some(encoding.clone()),
		},
	)
	.unwrap();

	let loaded = CatalogStore::find_series(&mut Transaction::Admin(&mut txn), created.id).unwrap().unwrap();
	assert_eq!(loaded.encoding, Some(encoding));
}
