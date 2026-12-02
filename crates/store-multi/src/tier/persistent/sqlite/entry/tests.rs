// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::{
	buffer::RingBufferId,
	object::{TableId, ViewId},
};

use super::*;

#[test]
fn every_constructible_entry_kind_survives_the_name_round_trip() {
	let mut covered = 0;
	for tag in 0..=u8::MAX {
		for id in [0u64, 1, 16_391, u64::MAX] {
			let Some(storage) = StorageId::from_type_tag(tag, id) else {
				continue;
			};
			for kind in [
				EntryKind::Source(storage, EntryLayout::Row),
				EntryKind::Source(storage, EntryLayout::Series),
				EntryKind::PartitionedSource(storage, EntryLayout::Row),
				EntryKind::PartitionedSource(storage, EntryLayout::Series),
			] {
				assert_eq!(
					current_table_name_to_entry(&current_table_name(kind)),
					Some(kind),
					"{kind:?} at type tag {tag} did not survive the round trip"
				);
				covered += 1;
			}
		}
	}

	assert_eq!(current_table_name_to_entry(&current_table_name(EntryKind::Multi)), Some(EntryKind::Multi));
	assert!(covered > 0, "the sweep constructed no kinds at all, so it proved nothing about any of them");
}

#[test]
fn a_view_entry_round_trips_on_both_the_source_and_the_partitioned_branch() {
	let storage = StorageId::view(ViewId(42));
	let row = EntryKind::Source(storage, EntryLayout::Row);
	let partitioned = EntryKind::PartitionedSource(storage, EntryLayout::Row);

	assert_eq!(current_table_name(row), "source_1_2_42__current");
	assert_eq!(current_table_name(partitioned), "partsource_1_2_42__current");

	assert_eq!(
		current_table_name_to_entry("source_1_2_42__current"),
		Some(row),
		"a view's row table must parse back to the view, not to the table of the same id"
	);
	assert_eq!(
		current_table_name_to_entry("partsource_1_2_42__current"),
		Some(partitioned),
		"a view's partitioned row table must parse back to the view, not to the table of the same id"
	);
}

#[test]
fn a_view_names_its_rows_and_its_series_rows_apart() {
	let storage = StorageId::view(ViewId(42));

	assert_ne!(
		current_table_name(EntryKind::Source(storage, EntryLayout::Row)),
		current_table_name(EntryKind::Source(storage, EntryLayout::Series))
	);
	assert_ne!(
		current_table_name(EntryKind::PartitionedSource(storage, EntryLayout::Row)),
		current_table_name(EntryKind::PartitionedSource(storage, EntryLayout::Series))
	);
}

#[test]
fn the_static_mapping_decides_row_layouts_and_defers_every_series_layout() {
	let storage = StorageId::view(ViewId(42));

	assert_eq!(sqlite_schema(EntryKind::Source(storage, EntryLayout::Row)), SqliteSchema::Row);
	assert_eq!(sqlite_schema(EntryKind::PartitionedSource(storage, EntryLayout::Row)), SqliteSchema::Partitioned);
	assert_eq!(sqlite_schema(EntryKind::Source(storage, EntryLayout::Series)), SqliteSchema::Blob);
	assert_eq!(sqlite_schema(EntryKind::PartitionedSource(storage, EntryLayout::Series)), SqliteSchema::Blob);
	assert_eq!(sqlite_schema(EntryKind::Multi), SqliteSchema::Blob);
}

fn cols(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
	pairs.iter().map(|(name, ty)| ((*name).to_string(), (*ty).to_string())).collect()
}

fn blob_columns() -> Vec<(String, String)> {
	cols(&[("key", "BLOB"), ("version", "BLOB"), ("value", "BLOB"), ("updated_at", "INTEGER")])
}

fn narrow_series_columns() -> Vec<(String, String)> {
	cols(&[
		("variant_tag", "INTEGER"),
		("key", "INTEGER"),
		("sequence", "INTEGER"),
		("version", "BLOB"),
		("value", "BLOB"),
		("updated_at", "INTEGER"),
	])
}

fn narrow_partitioned_series_columns() -> Vec<(String, String)> {
	cols(&[
		("partition_hi", "INTEGER"),
		("partition_lo", "INTEGER"),
		("variant_tag", "INTEGER"),
		("key", "INTEGER"),
		("sequence", "INTEGER"),
		("version", "BLOB"),
		("value", "BLOB"),
		("updated_at", "INTEGER"),
	])
}

#[test]
fn an_existing_blob_series_table_is_still_read_as_a_blob_table() {
	assert_eq!(series_schema_from_columns(SqliteSchema::Series, &blob_columns()), Some(SqliteSchema::Blob));
	assert_eq!(
		series_schema_from_columns(SqliteSchema::PartitionedSeries, &blob_columns()),
		Some(SqliteSchema::Blob)
	);
}

#[test]
fn a_table_that_does_not_exist_yet_is_created_narrow() {
	assert_eq!(series_schema_from_columns(SqliteSchema::Series, &[]), Some(SqliteSchema::Series));
	assert_eq!(
		series_schema_from_columns(SqliteSchema::PartitionedSeries, &[]),
		Some(SqliteSchema::PartitionedSeries)
	);
}

#[test]
fn an_existing_narrow_table_keeps_its_narrow_schema() {
	assert_eq!(
		series_schema_from_columns(SqliteSchema::Series, &narrow_series_columns()),
		Some(SqliteSchema::Series)
	);
	assert_eq!(
		series_schema_from_columns(SqliteSchema::PartitionedSeries, &narrow_partitioned_series_columns()),
		Some(SqliteSchema::PartitionedSeries)
	);
}

#[test]
fn a_partitioned_table_is_never_mistaken_for_an_unpartitioned_one() {
	assert_eq!(
		series_schema_from_columns(SqliteSchema::Series, &narrow_partitioned_series_columns()),
		None,
		"a partitioned table must not resolve to the unpartitioned narrow schema"
	);
	assert_eq!(
		series_schema_from_columns(SqliteSchema::PartitionedSeries, &narrow_series_columns()),
		None,
		"an unpartitioned table must not resolve to the partitioned narrow schema"
	);
}

#[test]
fn a_layout_the_probe_does_not_recognise_is_refused_rather_than_guessed() {
	assert_eq!(series_schema_from_columns(SqliteSchema::Series, &cols(&[("key", "INTEGER")])), None);
	assert_eq!(
		series_schema_from_columns(
			SqliteSchema::Series,
			&cols(&[("variant_tag", "INTEGER"), ("key", "INTEGER")])
		),
		None,
		"a half narrow table is missing the sequence column and must not be read as narrow"
	);
	assert_eq!(series_schema_from_columns(SqliteSchema::Series, &cols(&[("what", "TEXT")])), None);
}

#[test]
fn only_a_series_entry_kind_asks_the_probe_anything() {
	let storage = StorageId::view(ViewId(42));
	assert_eq!(narrow_series_schema(EntryKind::Source(storage, EntryLayout::Row)), None);
	assert_eq!(narrow_series_schema(EntryKind::PartitionedSource(storage, EntryLayout::Row)), None);
	assert_eq!(narrow_series_schema(EntryKind::Multi), None);
	assert_eq!(narrow_series_schema(EntryKind::Source(storage, EntryLayout::Series)), Some(SqliteSchema::Series));
	assert_eq!(
		narrow_series_schema(EntryKind::PartitionedSource(storage, EntryLayout::Series)),
		Some(SqliteSchema::PartitionedSeries)
	);
}

#[test]
fn every_narrow_schema_reports_as_many_columns_as_it_names() {
	assert_eq!(SqliteSchema::Series.key_column_count(), SERIES_KEY_COLUMNS.len());
	assert_eq!(SqliteSchema::PartitionedSeries.key_column_count(), PARTITIONED_SERIES_KEY_COLUMNS.len());
	assert_eq!(
		SqliteSchema::Series.series_key_columns().map(<[&str]>::len),
		Some(SqliteSchema::Series.key_column_count())
	);
	assert_eq!(
		SqliteSchema::PartitionedSeries.series_key_columns().map(<[&str]>::len),
		Some(SqliteSchema::PartitionedSeries.key_column_count())
	);
}

#[test]
fn a_table_and_a_view_at_the_same_id_get_distinct_partitioned_table_names() {
	let table = EntryKind::PartitionedSource(StorageId::table(TableId(42)), EntryLayout::Row);
	let view = EntryKind::PartitionedSource(StorageId::view(ViewId(42)), EntryLayout::Row);

	assert_ne!(current_table_name(table), current_table_name(view));
}

#[test]
fn two_storage_variants_at_the_same_id_get_distinct_table_names() {
	let table = EntryKind::Source(StorageId::table(TableId(5)), EntryLayout::Row);
	let ringbuffer = EntryKind::Source(StorageId::ringbuffer(RingBufferId(5)), EntryLayout::Row);

	assert_ne!(
		current_table_name(table),
		current_table_name(ringbuffer),
		"a table and a ring buffer sharing id 5 must not share a persistent table"
	);
}

#[test]
fn a_name_the_formatter_never_produces_is_rejected_rather_than_guessed() {
	assert_eq!(current_table_name_to_entry("sqlite_sequence"), None);
	assert_eq!(current_table_name_to_entry("source_1_1_5"), None);
	assert_eq!(current_table_name_to_entry("source_1_1__current"), None);
	assert_eq!(current_table_name_to_entry("source_1_0_5__current"), None);
	assert_eq!(current_table_name_to_entry("source_1_notatag_5__current"), None);
	assert_eq!(current_table_name_to_entry("partsource_1_0_5__current"), None);
	assert_eq!(
		current_table_name_to_entry("source_0_2_5__current"),
		None,
		"no layout carries tag 0, so a name claiming one must not resolve to a real entry"
	);
	assert_eq!(
		current_table_name_to_entry("source_2_5__current"),
		None,
		"the pre layout name shape must not resolve, or two shapes would name one physical table"
	);
	assert_eq!(
		current_table_name_to_entry("partsource_1_3_5__current"),
		None,
		"a virtual table holds no rows, so its tag must never name a partitioned entry"
	);
	assert_eq!(
		current_table_name_to_entry("partsource_1_5_5__current"),
		None,
		"a dictionary holds no rows, so its tag must never name a partitioned entry"
	);
}
