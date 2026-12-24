// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::from_utf8;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::{EntryKind, EntryLayout, storage_key};
use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::SeriesId,
			object::{TableId, ViewId},
		},
		storage::StorageId,
	},
	key::{
		row::{RowKey, meta::RowSequenceKey, partitioned::PartitionedRowKey},
		series::{SeriesRowKey, partitioned::PartitionedSeriesRowKey},
	},
};
use reifydb_value::{
	byte_size::ByteSize,
	value::{partition::Partition, row_number::RowNumber},
};

use super::{
	CommitVersion, CowVec, MultiPointConfig, MultiPointDomain, MultiPointRow, MultiPointTier, MultiReadMetrics,
	PointConfig, RowBytes, VersionedGetResult,
};
use crate::cache::point::PointDomain;

const TABLE: EntryKind = EntryKind::Source(StorageId::Table(TableId::persistent(1)), EntryLayout::Row);

const PART_SERIES: EntryKind =
	EntryKind::PartitionedSource(StorageId::Series(SeriesId::persistent(3)), EntryLayout::Series);
const PART_ROW: EntryKind = EntryKind::PartitionedSource(StorageId::Table(TableId::persistent(1)), EntryLayout::Row);

fn tier() -> MultiPointTier {
	MultiPointTier::new(MultiPointConfig {
		total_bytes: Some(ByteSize::from_mib(4)),
		shards: 4,
	})
	.expect("a configured budget yields a tier")
}

fn row_key(n: u64) -> EncodedKey {
	RowKey {
		storage: StorageId::Table(TableId::persistent(1)),
		row: RowNumber(n),
	}
	.encode()
}

fn used(tier: &MultiPointTier) -> u64 {
	tier.shard_metrics().into_iter().map(|shard| shard.used.as_bytes()).sum()
}

fn totals(tier: &MultiPointTier) -> MultiReadMetrics {
	tier.read_metrics().into_iter().fold(MultiReadMetrics::default(), |mut acc, shard| {
		acc.hits += shard.hits;
		acc.misses += shard.misses;
		acc
	})
}

fn value(body: &str) -> Option<CowVec<u8>> {
	Some(CowVec::new(body.as_bytes().to_vec()))
}

fn read(tier: &MultiPointTier, table: EntryKind, key: &EncodedKey) -> Option<String> {
	match tier.get(table, storage_key(key).1, key, CommitVersion(1)) {
		VersionedGetResult::Value {
			value,
			..
		} => Some(from_utf8(value.as_ref()).expect("test bodies are utf8").to_string()),
		_ => None,
	}
}

fn row(version: u64, body: &str) -> MultiPointRow {
	MultiPointRow::new(CommitVersion(version), value(body))
}

fn body(slot: &Option<CowVec<u8>>) -> &str {
	from_utf8(slot.as_ref().expect("the slot must carry a value")).expect("test bodies are utf8")
}

#[test]
fn an_older_write_is_refused_rather_than_seated() {
	let mut resident = row(5, "new");

	assert!(!MultiPointDomain::supersede(&mut resident, row(3, "old")), "an older write must be refused");
	assert_eq!(resident.version, CommitVersion(5), "the refusal moved the version backwards");
	assert_eq!(body(&resident.value), "new", "the refusal took the older value");
}

#[test]
fn a_write_at_the_same_version_replaces_the_value() {
	let mut resident = row(5, "first");

	assert!(MultiPointDomain::supersede(&mut resident, row(5, "second")), "a same-version write must land");
	assert_eq!(body(&resident.value), "second", "the newer value at the same version never landed");
}

#[test]
fn a_reader_below_the_cached_version_is_not_served_at_all() {
	let mut resident = row(5, "old");
	MultiPointDomain::supersede(&mut resident, row(9, "new"));

	assert!(resident.at(CommitVersion(7)).is_none(), "a reader below the cached version must fall through");
}

#[test]
fn a_reader_at_the_current_version_is_served_the_newest_value() {
	let mut resident = row(5, "old");
	MultiPointDomain::supersede(&mut resident, row(9, "new"));

	let (version, served) = resident.at(CommitVersion(9)).expect("the cached row must answer its own version");
	assert_eq!(version, CommitVersion(9));
	assert_eq!(body(served), "new");
}

#[test]
fn the_footprint_counts_only_the_newest_value() {
	let mut resident = row(5, "aaaa");
	let current_only = resident.row_bytes();
	MultiPointDomain::supersede(&mut resident, row(9, "bbbbbbbb"));

	assert_eq!(current_only, 4);
	assert_eq!(resident.row_bytes(), 8, "a displaced value is gone and must not be charged for");
}

#[test]
fn a_read_at_the_current_version_is_a_hit() {
	let tier = tier();
	let key = row_key(1);
	tier.insert(TABLE, vec![(key.clone(), CommitVersion(5), value("five"))]);

	match tier.get(TABLE, storage_key(&key).1, &key, CommitVersion(7)) {
		VersionedGetResult::Value {
			value,
			version,
		} => {
			assert_eq!(version, CommitVersion(5));
			assert_eq!(value.as_ref(), b"five");
		}
		other => panic!("expected the cached value, got {other:?}"),
	}
	assert_eq!(
		totals(&tier),
		MultiReadMetrics {
			hits: 1,
			misses: 0
		}
	);
}

#[test]
fn a_read_below_the_newest_version_is_a_miss_even_when_an_older_one_was_cached() {
	let tier = tier();
	let key = row_key(2);
	tier.insert(TABLE, vec![(key.clone(), CommitVersion(5), value("five"))]);
	tier.insert(TABLE, vec![(key.clone(), CommitVersion(9), value("nine"))]);

	assert!(
		matches!(tier.get(TABLE, storage_key(&key).1, &key, CommitVersion(6)), VersionedGetResult::NotFound),
		"a version between the two may have been skipped, so the displaced value must never be served"
	);
	assert_eq!(
		totals(&tier),
		MultiReadMetrics {
			hits: 0,
			misses: 1
		}
	);
}

#[test]
fn a_read_below_every_cached_version_is_a_miss_not_a_hit() {
	let tier = tier();
	let key = row_key(3);
	tier.insert(TABLE, vec![(key.clone(), CommitVersion(5), value("five"))]);
	tier.insert(TABLE, vec![(key.clone(), CommitVersion(9), value("nine"))]);

	assert!(matches!(tier.get(TABLE, storage_key(&key).1, &key, CommitVersion(2)), VersionedGetResult::NotFound));
	assert_eq!(
		totals(&tier),
		MultiReadMetrics {
			hits: 0,
			misses: 1
		},
		"the key was resident, so scoring residency alone would call this a hit and hide a reader the cache could not answer"
	);
}

#[test]
fn a_cached_tombstone_reads_back_as_a_tombstone() {
	let tier = tier();
	let key = row_key(4);
	tier.insert(TABLE, vec![(key.clone(), CommitVersion(5), None)]);

	assert!(matches!(tier.get(TABLE, storage_key(&key).1, &key, CommitVersion(7)), VersionedGetResult::Tombstone));
	assert_eq!(
		totals(&tier),
		MultiReadMetrics {
			hits: 1,
			misses: 0
		}
	);
}

#[test]
fn a_key_never_cached_reads_as_a_miss() {
	let tier = tier();
	let key = row_key(5);

	assert!(matches!(tier.get(TABLE, storage_key(&key).1, &key, CommitVersion(7)), VersionedGetResult::NotFound));
	assert_eq!(
		totals(&tier),
		MultiReadMetrics {
			hits: 0,
			misses: 1
		}
	);
}

#[test]
fn a_row_key_is_cached_by_its_narrow_identity_not_its_whole_encoded_key() {
	let narrow = tier();
	narrow.insert(TABLE, vec![(row_key(1), CommitVersion(1), value("v"))]);

	let opaque_key = RowSequenceKey::encoded(StorageId::Table(TableId::persistent(1)));
	let opaque = tier();
	opaque.insert(EntryKind::Multi, vec![(opaque_key.clone(), CommitVersion(1), value("v"))]);

	assert_eq!(storage_key(&opaque_key).1, None, "the control key must have no narrow shape");
	assert!(
		used(&narrow) < used(&opaque),
		"a narrow row entry must charge less than the same value under a key with no identity ({} vs {})",
		used(&narrow),
		used(&opaque)
	);
}

#[test]
fn a_view_row_and_a_view_series_row_at_the_same_numbers_do_not_share_a_slot() {
	let tier = tier();
	let row = RowKey::encoded(StorageId::View(ViewId(3)), RowNumber(5));
	let series = SeriesRowKey {
		storage: StorageId::View(ViewId(3)),
		variant_tag: None,
		key: 5,
		sequence: 5,
	}
	.encode();
	let (row_entry, _) = storage_key(&row);
	let (series_entry, _) = storage_key(&series);

	assert_eq!(row_entry, EntryKind::Source(StorageId::View(ViewId(3)), EntryLayout::Row));
	assert_eq!(series_entry, EntryKind::Source(StorageId::View(ViewId(3)), EntryLayout::Series));
	assert_ne!(row_entry, series_entry, "one view entry must not hold two layouts");

	tier.insert(row_entry, vec![(row.clone(), CommitVersion(1), value("plain"))]);
	tier.insert(series_entry, vec![(series.clone(), CommitVersion(1), value("point"))]);

	assert_eq!(read(&tier, row_entry, &row), Some("plain".to_string()));
	assert_eq!(read(&tier, series_entry, &series), Some("point".to_string()));
}

#[test]
fn a_series_row_is_cached_by_its_narrow_identity_not_its_whole_encoded_key() {
	let narrow = tier();
	let series = SeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(3)),
		variant_tag: None,
		key: 5,
		sequence: 5,
	}
	.encode();
	assert!(storage_key(&series).1.is_some(), "a series row must carry an identity");
	narrow.insert(storage_key(&series).0, vec![(series.clone(), CommitVersion(1), value("v"))]);

	let opaque_key = RowSequenceKey::encoded(StorageId::Table(TableId::persistent(1)));
	let opaque = tier();
	opaque.insert(EntryKind::Multi, vec![(opaque_key, CommitVersion(1), value("v"))]);

	assert!(
		used(&narrow) < used(&opaque),
		"a narrow series entry must charge less than a key with no identity ({} vs {})",
		used(&narrow),
		used(&opaque)
	);
}

#[test]
fn a_partitioned_series_row_lands_in_its_own_drawer() {
	let tier = tier();
	let one = PartitionedSeriesRowKey::encoded(
		StorageId::series(SeriesId::persistent(3)),
		Partition::from_encoded(&[1]),
		None,
		5,
		5,
	);
	let two = PartitionedSeriesRowKey::encoded(
		StorageId::series(SeriesId::persistent(3)),
		Partition::from_encoded(&[2]),
		None,
		5,
		5,
	);
	assert_eq!(storage_key(&one).0, PART_SERIES, "the router must place a partitioned series row here");

	tier.insert(PART_SERIES, vec![(one.clone(), CommitVersion(1), value("one"))]);
	tier.insert(PART_SERIES, vec![(two.clone(), CommitVersion(1), value("two"))]);

	assert_eq!(read(&tier, PART_SERIES, &one), Some("one".to_string()));
	assert_eq!(read(&tier, PART_SERIES, &two), Some("two".to_string()));
}

#[test]
fn a_row_and_a_partitioned_row_at_the_same_number_do_not_share_a_slot() {
	let tier = tier();
	let partitioned = PartitionedRowKey::encoded(
		StorageId::Table(TableId::persistent(1)),
		Partition::from_encoded(&[7]),
		RowNumber(1),
	);

	tier.insert(TABLE, vec![(row_key(1), CommitVersion(1), value("plain"))]);
	tier.insert(PART_ROW, vec![(partitioned.clone(), CommitVersion(1), value("part"))]);

	match tier.get(TABLE, storage_key(&row_key(1)).1, &row_key(1), CommitVersion(1)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), b"plain", "the partitioned write overwrote the plain row"),
		other => panic!("the plain row must still be cached, got {other:?}"),
	}
	match tier.get(PART_ROW, storage_key(&partitioned).1, &partitioned, CommitVersion(1)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), b"part", "the plain write overwrote the partitioned row"),
		other => panic!("the partitioned row must still be cached, got {other:?}"),
	}
}

#[test]
fn a_clone_shares_the_entries_and_the_counters() {
	let original = tier();
	let clone = original.clone();
	original.insert(TABLE, vec![(row_key(9), CommitVersion(5), value("five"))]);

	assert!(
		matches!(
			clone.get(TABLE, storage_key(&row_key(9)).1, &row_key(9), CommitVersion(7)),
			VersionedGetResult::Value { .. }
		),
		"a clone must observe a write made through the original"
	);
	assert_eq!(totals(&original).hits, 1, "the read counters must be shared, not duplicated per handle");
}

#[test]
fn accounting_survives_supersede_and_echo_churn() {
	let churned = tier();
	churned.insert(TABLE, vec![(row_key(1), CommitVersion(5), value("aaa"))]);
	churned.insert(TABLE, vec![(row_key(1), CommitVersion(9), value("bbbbb"))]);
	churned.insert(TABLE, vec![(row_key(1), CommitVersion(9), value("bbbbb"))]);
	churned.insert(TABLE, vec![(row_key(2), CommitVersion(5), value("cc"))]);
	churned.insert(TABLE, vec![(row_key(2), CommitVersion(9), value("d"))]);

	let survivor = tier();
	survivor.insert(TABLE, vec![(row_key(1), CommitVersion(9), value("bbbbb"))]);
	survivor.insert(TABLE, vec![(row_key(2), CommitVersion(9), value("d"))]);

	assert_eq!(
		used(&churned),
		used(&survivor),
		"after supersedes and an echo only the newest rows remain and the total must say so"
	);
	assert!(used(&churned) > 0, "an empty total would satisfy the comparison without proving anything");
}

#[test]
fn two_tables_sharing_identical_key_bytes_do_not_collide() {
	let tier = tier();
	let shared_bytes = RowSequenceKey::encoded(StorageId::Table(TableId::persistent(1)));
	let table_a = EntryKind::Source(StorageId::Table(TableId::persistent(1)), EntryLayout::Row);
	let table_b = EntryKind::Source(StorageId::Table(TableId::persistent(2)), EntryLayout::Row);

	tier.insert(table_a, vec![(shared_bytes.clone(), CommitVersion(5), value("a"))]);
	tier.insert(table_b, vec![(shared_bytes.clone(), CommitVersion(5), value("b"))]);

	match tier.get(table_a, storage_key(&shared_bytes).1, &shared_bytes, CommitVersion(7)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), b"a", "table a's write must not be shadowed by table b's"),
		other => panic!("expected table a's value, got {other:?}"),
	}
	match tier.get(table_b, storage_key(&shared_bytes).1, &shared_bytes, CommitVersion(7)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), b"b", "table b's write must not be shadowed by table a's"),
		other => panic!("expected table b's value, got {other:?}"),
	}
}

#[test]
fn the_total_is_divided_by_the_shard_count() {
	let split = PointConfig::from(MultiPointConfig {
		total_bytes: Some(ByteSize::from_mib(64)),
		shards: 16,
	});
	assert_eq!(split.shard_bytes, Some(ByteSize::from_mib(4)));
	assert_eq!(split.shards, 16);

	let floored = PointConfig::from(MultiPointConfig {
		total_bytes: Some(ByteSize::from_bytes(17)),
		shards: 16,
	});
	assert_eq!(floored.shard_bytes, Some(ByteSize::from_bytes(1)), "the split must floor, never exceed the total");

	let disabled = PointConfig::from(MultiPointConfig {
		total_bytes: None,
		shards: 16,
	});
	assert_eq!(disabled.shard_bytes, None, "none must keep the cache disabled");
}
