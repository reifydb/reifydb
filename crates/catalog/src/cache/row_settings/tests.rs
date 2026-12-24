// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::id::object::TableId, row::Ttl};
use reifydb_value::value::duration::Duration;

use super::*;

fn settings(duration: Duration) -> RowSettings {
	RowSettings {
		ttl: Some(Ttl {
			duration,
		}),
	}
}

#[test]
fn test_set_and_find_row_settings() {
	let catalog = CatalogCache::new();
	let storage = StorageId::Table(TableId::persistent(1));
	let config = settings(Duration::from_minutes(5).unwrap());

	catalog.set_row_settings(storage, CommitVersion(1), Some(config.clone()));

	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(1)), Some(config.clone()));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(5)), Some(config));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(0)), None);
}

#[test]
fn test_row_settings_update() {
	let catalog = CatalogCache::new();
	let storage = StorageId::Table(TableId::persistent(42));

	let config_v1 = settings(Duration::from_minutes(5).unwrap());
	let config_v2 = settings(Duration::from_minutes(10).unwrap());

	catalog.set_row_settings(storage, CommitVersion(1), Some(config_v1.clone()));
	catalog.set_row_settings(storage, CommitVersion(2), Some(config_v2.clone()));

	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(1)), Some(config_v1));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(2)), Some(config_v2.clone()));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(10)), Some(config_v2));
}

#[test]
fn test_row_settings_deletion() {
	let catalog = CatalogCache::new();
	let storage = StorageId::Table(TableId::persistent(99));
	let config = settings(Duration::from_minutes(5).unwrap());

	catalog.set_row_settings(storage, CommitVersion(1), Some(config.clone()));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(1)), Some(config.clone()));

	catalog.set_row_settings(storage, CommitVersion(2), None);
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(2)), None);
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(1)), Some(config));
}

#[test]
fn test_row_settings_versioning() {
	let catalog = CatalogCache::new();
	let storage = StorageId::Table(TableId::persistent(100));

	let config_v1 = settings(Duration::from_minutes(1).unwrap());
	let config_v2 = settings(Duration::from_minutes(5).unwrap());
	let config_v3 = settings(Duration::from_days(1).unwrap());

	catalog.set_row_settings(storage, CommitVersion(10), Some(config_v1.clone()));
	catalog.set_row_settings(storage, CommitVersion(20), Some(config_v2.clone()));
	catalog.set_row_settings(storage, CommitVersion(30), Some(config_v3.clone()));

	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(5)), None);
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(10)), Some(config_v1.clone()));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(15)), Some(config_v1));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(20)), Some(config_v2.clone()));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(25)), Some(config_v2));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(30)), Some(config_v3.clone()));
	assert_eq!(catalog.find_row_settings_at(storage, CommitVersion(100)), Some(config_v3));
}
