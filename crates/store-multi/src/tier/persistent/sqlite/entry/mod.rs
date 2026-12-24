// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::store::{EntryKind, EntryLayout};
use reifydb_model::interface::catalog::storage::StorageId;

const CURRENT_SUFFIX: &str = "__current";

const SERIES_KEY_COLUMNS: [&str; 3] = ["variant_tag", "key", "sequence"];

const PARTITION_COLUMN: &str = "partition";

const PARTITIONED_SERIES_KEY_COLUMNS: [&str; 4] = [PARTITION_COLUMN, "variant_tag", "key", "sequence"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SqliteSchema {
	Blob,
	Row,
	Partitioned,
	Series,
	PartitionedSeries,
}

impl SqliteSchema {
	pub(crate) fn key_column_count(self) -> usize {
		match self {
			SqliteSchema::Blob | SqliteSchema::Row => 1,
			SqliteSchema::Partitioned => 2,
			SqliteSchema::Series => 3,
			SqliteSchema::PartitionedSeries => 4,
		}
	}

	pub(crate) fn series_key_columns(self) -> Option<&'static [&'static str]> {
		match self {
			SqliteSchema::Series => Some(&SERIES_KEY_COLUMNS),
			SqliteSchema::PartitionedSeries => Some(&PARTITIONED_SERIES_KEY_COLUMNS),
			SqliteSchema::Blob | SqliteSchema::Row | SqliteSchema::Partitioned => None,
		}
	}
}

pub(crate) fn sqlite_schema(table: EntryKind) -> SqliteSchema {
	match table {
		EntryKind::Source(_, EntryLayout::Row) => SqliteSchema::Row,
		EntryKind::PartitionedSource(_, EntryLayout::Row) => SqliteSchema::Partitioned,
		EntryKind::Multi
		| EntryKind::VolatileState(_)
		| EntryKind::Source(_, EntryLayout::Series | EntryLayout::SortedView)
		| EntryKind::PartitionedSource(_, EntryLayout::Series | EntryLayout::SortedView) => SqliteSchema::Blob,
	}
}

pub(crate) fn narrow_series_schema(table: EntryKind) -> Option<SqliteSchema> {
	match table {
		EntryKind::Source(_, EntryLayout::Series) => Some(SqliteSchema::Series),
		EntryKind::PartitionedSource(_, EntryLayout::Series) => Some(SqliteSchema::PartitionedSeries),
		EntryKind::Multi
		| EntryKind::VolatileState(_)
		| EntryKind::Source(_, EntryLayout::Row | EntryLayout::SortedView)
		| EntryKind::PartitionedSource(_, EntryLayout::Row | EntryLayout::SortedView) => None,
	}
}

fn declared_type<'a>(columns: &'a [(String, String)], name: &str) -> Option<&'a str> {
	columns.iter().find(|(column, _)| column == name).map(|(_, declared)| declared.as_str())
}

pub(crate) fn series_schema_from_columns(narrow: SqliteSchema, columns: &[(String, String)]) -> Option<SqliteSchema> {
	let expected = narrow.series_key_columns()?;
	if columns.is_empty() {
		return Some(narrow);
	}
	let narrow_columns_present = expected.iter().all(|name| {
		let stored = match *name == PARTITION_COLUMN {
			true => "BLOB",
			false => "INTEGER",
		};
		declared_type(columns, name).is_some_and(|ty| ty.eq_ignore_ascii_case(stored))
	});
	let partitioned_columns_present = declared_type(columns, PARTITION_COLUMN).is_some();
	if narrow_columns_present && (narrow == SqliteSchema::PartitionedSeries || !partitioned_columns_present) {
		return Some(narrow);
	}
	if declared_type(columns, "variant_tag").is_none()
		&& declared_type(columns, "key").is_some_and(|ty| ty.eq_ignore_ascii_case("BLOB"))
	{
		return Some(SqliteSchema::Blob);
	}
	None
}

fn entry_id_to_name(kind: EntryKind) -> String {
	match kind {
		EntryKind::Multi => "multi".to_string(),
		EntryKind::Source(id, layout) => {
			format!("source_{}_{}_{}", layout.type_tag(), id.type_tag(), id.as_u64())
		}
		EntryKind::PartitionedSource(id, layout) => {
			format!("partsource_{}_{}_{}", layout.type_tag(), id.type_tag(), id.as_u64())
		}
		EntryKind::VolatileState(id) => format!("volatile_{}_{}", id.type_tag(), id.as_u64()),
	}
}

fn name_to_entry_id(name: &str) -> Option<EntryKind> {
	if name == "multi" {
		return Some(EntryKind::Multi);
	}
	if let Some(rest) = name.strip_prefix("source_") {
		let (layout, tag, id) = split_layout_tag_and_id(rest)?;
		return StorageId::from_type_tag(tag, id).map(|storage| EntryKind::Source(storage, layout));
	}
	if let Some(rest) = name.strip_prefix("partsource_") {
		let (layout, tag, id) = split_layout_tag_and_id(rest)?;
		return StorageId::from_type_tag(tag, id).map(|storage| EntryKind::PartitionedSource(storage, layout));
	}
	None
}

fn split_layout_tag_and_id(rest: &str) -> Option<(EntryLayout, u8, u64)> {
	let (layout, rest) = rest.split_once('_')?;
	let (tag, id) = rest.split_once('_')?;
	Some((EntryLayout::from_type_tag(layout.parse().ok()?)?, tag.parse().ok()?, id.parse().ok()?))
}

pub(crate) fn current_table_name(kind: EntryKind) -> String {
	format!("{}{}", entry_id_to_name(kind), CURRENT_SUFFIX)
}

pub(crate) fn current_table_name_to_entry(name: &str) -> Option<EntryKind> {
	name.strip_suffix(CURRENT_SUFFIX).and_then(name_to_entry_id)
}

#[cfg(test)]
mod tests;
