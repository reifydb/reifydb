// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{CommitVersion, TimeSource},
	interface::catalog::{
		id::durability::Durability,
		series::{SeriesEncoding, SeriesKey},
	},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_value::fragment::Fragment;

use super::*;
use crate::{
	cache::load::CatalogCacheLoader, store::series::create::SeriesToCreate, test_utils::ensure_test_namespace,
};

#[test]
fn the_cache_loader_keeps_the_encoding() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);
	let encoding = SeriesEncoding {
		name: "delta".to_string(),
		config: vec![9, 8, 7],
	};
	let created = CatalogStore::create_series(
		&mut txn,
		SeriesToCreate {
			namespace: namespace.id(),
			name: Fragment::internal("encoded"),
			columns: vec![],
			tag: None,
			key: SeriesKey::Integer {
				column: "k".to_string(),
			},
			partition_by: vec![],
			time: TimeSource::Processing,
			encoding: Some(encoding.clone()),
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	let catalog = CatalogCache::new();
	CatalogCacheLoader::load_all(&mut Transaction::Admin(&mut txn), &catalog).unwrap();

	let cached = catalog.find_series_at(created.id, CommitVersion(u64::MAX)).expect("series in the cache");
	assert_eq!(cached.encoding, Some(encoding));
}
