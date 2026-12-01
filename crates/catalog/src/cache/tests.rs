// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::config::{ConfigKey, GetConfig};
use reifydb_value::value::{Value, duration::Duration as TypeDuration, value_type::ValueType};

use super::{CatalogCache, CatalogError, CommitVersion};

#[test]
fn test_set_optional_duration_zero_is_rejected() {
	let catalog = CatalogCache::new();
	let zero = Value::Duration(TypeDuration::from_seconds(0).unwrap());

	let err = catalog.set_config(ConfigKey::MetricsSnapshotInterval, CommitVersion(1), zero).unwrap_err();
	let msg = format!("{err}");
	assert!(msg.contains("METRICS_SNAPSHOT_INTERVAL"), "expected key in error: {msg}");
	assert!(msg.contains("greater than zero"), "expected reason in error: {msg}");

	assert!(matches!(
		catalog.get_config(ConfigKey::MetricsSnapshotInterval),
		Value::None {
			inner: ValueType::Duration
		}
	));
}

#[test]
fn test_set_optional_duration_negative_is_rejected() {
	let catalog = CatalogCache::new();
	let negative = Value::Duration(TypeDuration::from_seconds(-30).unwrap());
	let err = catalog.set_config(ConfigKey::MetricsSnapshotInterval, CommitVersion(1), negative).unwrap_err();
	assert_eq!(err.code, "CA_053");
}

#[test]
fn test_set_optional_duration_positive_is_accepted_and_visible() {
	let catalog = CatalogCache::new();
	let ten_sec = Value::Duration(TypeDuration::from_seconds(10).unwrap());

	catalog.set_config(ConfigKey::MetricsSnapshotInterval, CommitVersion(1), ten_sec.clone()).unwrap();
	assert_eq!(catalog.get_config(ConfigKey::MetricsSnapshotInterval), ten_sec);

	let opt = catalog.get_config_duration_opt(ConfigKey::MetricsSnapshotInterval);
	assert_eq!(opt, Some(TypeDuration::from_seconds(10).unwrap()));
}

#[test]
fn test_set_optional_duration_to_typed_none_is_accepted() {
	let catalog = CatalogCache::new();
	catalog.set_config(
		ConfigKey::MetricsSnapshotInterval,
		CommitVersion(1),
		Value::Duration(TypeDuration::from_seconds(30).unwrap()),
	)
	.unwrap();

	catalog.set_config(
		ConfigKey::MetricsSnapshotInterval,
		CommitVersion(2),
		Value::None {
			inner: ValueType::Duration,
		},
	)
	.unwrap();

	assert_eq!(catalog.get_config_duration_opt(ConfigKey::MetricsSnapshotInterval), None);
}

#[test]
fn test_set_optional_duration_wrong_type_returns_type_mismatch_not_validate_error() {
	let catalog = CatalogCache::new();
	let bad = Value::Boolean(true);
	let err = catalog.set_config(ConfigKey::MetricsSnapshotInterval, CommitVersion(1), bad).unwrap_err();
	assert_eq!(err.code, "CA_052", "expected ConfigTypeMismatch (CA_052)");
}

#[test]
fn test_expire_interval_accepts_zero() {
	let catalog = CatalogCache::new();
	let zero = Value::Duration(TypeDuration::from_seconds(0).unwrap());
	assert!(catalog.set_config(ConfigKey::ExpireInterval, CommitVersion(1), zero).is_ok());
}

#[allow(dead_code)]
fn _force_use(_: CatalogError) {}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "bootstrap override is still pending")]
fn reading_a_key_with_a_pending_override_panics() {
	let cache = CatalogCache::new();
	cache.mark_pending_config_overrides([ConfigKey::MultiPointBufferTotalBytes]);
	let _ = cache.get_config(ConfigKey::MultiPointBufferTotalBytes);
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "bootstrap override is still pending")]
fn versioned_reads_are_guarded_too() {
	let cache = CatalogCache::new();
	cache.mark_pending_config_overrides([ConfigKey::MultiPointBufferTotalBytes]);
	let _ = cache.get_config_at(ConfigKey::MultiPointBufferTotalBytes, CommitVersion(1));
}

#[cfg(reifydb_assertions)]
#[test]
fn keys_without_pending_overrides_stay_readable() {
	let cache = CatalogCache::new();
	cache.mark_pending_config_overrides([ConfigKey::MultiPointBufferTotalBytes]);
	let _ = cache.get_config(ConfigKey::MetricsSnapshotInterval);
}

#[cfg(reifydb_assertions)]
#[test]
fn clearing_reopens_reads() {
	let cache = CatalogCache::new();
	cache.mark_pending_config_overrides([ConfigKey::MultiPointBufferTotalBytes]);
	cache.clear_pending_config_overrides();
	let _ = cache.get_config(ConfigKey::MultiPointBufferTotalBytes);
}
