// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::shown_name, id::object::NamespaceId, partition::PartitionColumn, series::SeriesEncoding,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		column_count::ColumnCount, constraint::TypeConstraint, sumtype::SumTypeId, system_columns::SystemColumn,
	},
};

use crate::CatalogStore;

const PARTITION_BY_FIELD: &str = "partition_by";
const COLUMNS_MAX: usize = ColumnCount::MAX.columns() - SystemColumn::ALL.len();

fn invalid(kind: CatalogObjectKind, name: &Fragment, field: &'static str, reason: &str) -> CatalogError {
	CatalogError::InvalidDefinition {
		kind,
		name: name.text().to_string(),
		field,
		reason: reason.to_string(),
		fragment: name.clone(),
	}
}

pub fn reject_too_many_columns(kind: CatalogObjectKind, name: &Fragment, count: usize) -> Result<(), ValueError> {
	if count > COLUMNS_MAX {
		return Err(invalid(kind, name, "columns", &format!("must be at most {COLUMNS_MAX}")).into());
	}
	Ok(())
}

pub(crate) fn reject_columns_named_twice<'a>(
	kind: CatalogObjectKind,
	namespace: &str,
	object: &Fragment,
	columns: impl IntoIterator<Item = (&'a Fragment, &'a TypeConstraint)>,
) -> Result<(), ValueError> {
	let mut taken = HashSet::new();
	for (name, constraint) in columns {
		let name = name.text();
		let shown = shown_name(name, constraint);
		if taken.contains(name) || taken.contains(shown) {
			return Err(CatalogError::ColumnAlreadyExists {
				kind,
				namespace: namespace.to_string(),
				name: object.text().to_string(),
				column: shown.to_string(),
				fragment: Fragment::None,
			}
			.into());
		}
		taken.extend([name, shown]);
	}
	Ok(())
}

pub(crate) fn namespace_name(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<String, ValueError> {
	Ok(CatalogStore::find_namespace(&mut Transaction::Admin(txn), namespace)?
		.map(|found| found.name().to_string())
		.unwrap_or_else(|| format!("namespace_{namespace}")))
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
