// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{CommitVersion, TimeSource},
	interface::catalog::{
		id::{durability::Durability, object::NamespaceId},
		series::{Series, TimestampPrecision},
		storage::StorageId,
	},
};
use reifydb_testing::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::fragment::Fragment;

use super::*;
use crate::{
	CatalogStore,
	cache::{CatalogCache, load::CatalogCacheLoader},
	test_utils::ensure_test_namespace,
};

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
			durability: Durability::Persistent,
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
			durability: Durability::Persistent,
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
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	let loaded = CatalogStore::find_series(&mut Transaction::Admin(&mut txn), created.id).unwrap().unwrap();
	assert_eq!(loaded.encoding, Some(encoding));
}

fn series_with(name: &str, durability: Durability) -> (TestAdminTransaction, NamespaceId, Series) {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn).id();
	let created = CatalogStore::create_series(
		&mut txn,
		SeriesToCreate {
			namespace,
			name: Fragment::internal(name),
			columns: vec![],
			tag: None,
			key: key(),
			partition_by: vec![],
			time: TimeSource::Processing,
			encoding: None,
			durability,
		},
	)
	.unwrap();
	(txn, namespace, created)
}

#[test]
fn a_series_created_volatile_gets_a_volatile_id_without_a_ttl() {
	// Without this a volatile series still needs a row ttl and the two settings are not independent.
	let (mut txn, _, created) = series_with("mem", Durability::Volatile);
	assert_eq!(created.id.durability(), Durability::Volatile);
	let settings =
		CatalogStore::find_row_settings(&mut Transaction::Admin(&mut txn), StorageId::Series(created.id));
	assert_eq!(settings.unwrap(), None);
}

#[test]
fn a_series_created_persistent_gets_a_persistent_id() {
	// Without the declared durability reaching the id every series would be created with one fixed durability.
	let (_txn, _, created) = series_with("disk", Durability::Persistent);
	assert_eq!(created.id.durability(), Durability::Persistent);
}

#[test]
fn a_volatile_series_is_found_volatile_by_id_and_by_name_after_a_cache_reload() {
	// Without the durability byte in the own row and the name link row a reloaded series reports persistent.
	let (mut txn, namespace, created) = series_with("mem", Durability::Volatile);
	let rx = &mut Transaction::Admin(&mut txn);

	let by_id = CatalogStore::find_series(rx, created.id).unwrap().expect("found by id");
	assert_eq!(by_id.id, created.id);
	let by_name = CatalogStore::find_series_by_name(rx, namespace, "mem").unwrap().expect("found by name");
	assert_eq!(by_name.id, created.id);

	let cache = CatalogCache::new();
	CatalogCacheLoader::load_all(rx, &cache).unwrap();
	let cached = cache.find_series_at(created.id, CommitVersion(u64::MAX)).expect("series in the cache");
	assert_eq!(cached.id.durability(), Durability::Volatile);
	let named = cache.find_series_by_name_at(namespace, "mem", CommitVersion(u64::MAX)).expect("name in the cache");
	assert_eq!(named.id, created.id);
}
