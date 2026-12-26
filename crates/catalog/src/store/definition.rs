// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::TimeSource,
	interface::catalog::{column::ColumnIndex, partition::PartitionColumn, series::SeriesEncoding},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::sumtype::SumTypeId};

use crate::error::{CatalogError, kind::CatalogObjectKind};

const PARTITION_BY_FIELD: &str = "partition_by";

fn invalid(kind: CatalogObjectKind, name: &Fragment, field: &'static str, reason: &str) -> CatalogError {
	CatalogError::InvalidDefinition {
		kind,
		name: name.text().to_string(),
		field,
		reason: reason.to_string(),
		fragment: name.clone(),
	}
}

pub fn column_index(kind: CatalogObjectKind, name: &Fragment, position: usize) -> Result<ColumnIndex, ValueError> {
	match u8::try_from(position) {
		Ok(index) => Ok(ColumnIndex(index)),
		Err(_) => Err(invalid(kind, name, "columns", "must be at most 256").into()),
	}
}

pub(crate) fn reject_invalid_column_list(
	kind: CatalogObjectKind,
	name: &Fragment,
	field: &'static str,
	columns: &[String],
) -> Result<(), ValueError> {
	if columns.iter().any(String::is_empty) {
		return Err(invalid(kind, name, field, "must not contain an empty column name").into());
	}
	if columns.iter().any(|column| column.contains(',')) {
		return Err(invalid(kind, name, field, "must not contain a column name with ','").into());
	}
	Ok(())
}

pub(crate) fn reject_invalid_partition_by(
	kind: CatalogObjectKind,
	name: &Fragment,
	partition_by: &[PartitionColumn],
) -> Result<(), ValueError> {
	let columns: Vec<String> = partition_by.iter().map(|column| column.name.clone()).collect();
	if columns.iter().any(|column| column.contains(':')) {
		return Err(invalid(kind, name, PARTITION_BY_FIELD, "must not contain a column name with ':'").into());
	}
	reject_invalid_column_list(kind, name, PARTITION_BY_FIELD, &columns)
}

pub(crate) fn reject_invalid_time(
	kind: CatalogObjectKind,
	name: &Fragment,
	time: &TimeSource,
) -> Result<(), ValueError> {
	if matches!(time, TimeSource::Event { ts } if ts.is_empty()) {
		return Err(invalid(kind, name, "time", "must name a timestamp column").into());
	}
	Ok(())
}

pub(crate) fn reject_zero_capacity(kind: CatalogObjectKind, name: &Fragment, capacity: u64) -> Result<(), ValueError> {
	if capacity == 0 {
		return Err(invalid(kind, name, "capacity", "must not be 0").into());
	}
	Ok(())
}

pub(crate) fn reject_zero_tag(
	kind: CatalogObjectKind,
	name: &Fragment,
	tag: Option<SumTypeId>,
) -> Result<(), ValueError> {
	if tag.is_some_and(|tag| tag.to_u64() == 0) {
		return Err(invalid(kind, name, "tag", "must not be 0").into());
	}
	Ok(())
}

pub(crate) fn reject_invalid_encoding(name: &Fragment, encoding: Option<&SeriesEncoding>) -> Result<(), ValueError> {
	let Some(encoding) = encoding else {
		return Ok(());
	};
	if encoding.name.is_empty() {
		return Err(invalid(CatalogObjectKind::Series, name, "encoding", "must have a name").into());
	}
	if encoding.config.is_empty() {
		return Err(invalid(CatalogObjectKind::Series, name, "encoding", "must have config bytes").into());
	}
	Ok(())
}

pub(crate) fn reject_empty_text(
	kind: CatalogObjectKind,
	name: &Fragment,
	field: &'static str,
	value: Option<&str>,
) -> Result<(), ValueError> {
	if value.is_some_and(str::is_empty) {
		return Err(invalid(kind, name, field, "must not be empty").into());
	}
	Ok(())
}
