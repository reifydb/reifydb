// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod list;
pub(crate) mod point;
pub(crate) mod range;

use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{dictionary::Dictionary, storage::StorageId, view::ViewStorageKind},
		resolved::object::ResolvedObject,
	},
	internal_err,
	key::{any::TaggedKey, row::RowKeyRange},
	value::{
		batch::{
			batch, empty_batch, empty_for,
			scalar::{is_scalar, scalar_value},
		},
		column::{builder::ColumnBuilder, headers::ColumnHeaders},
	},
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::{
	nodes::{RowKey as RqlRowKey, RowKeyPredicate},
	plan::logical::row_predicate::RowPredicate,
};
use reifydb_transaction::{
	multi::RangeScope,
	transaction::{ScanLayout, Transaction},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		system_columns::{SystemColumn, with_system_column},
		value_type::ValueType,
	},
};

use crate::vm::volcano::{
	query::QueryContext,
	scan::{empty_scan, guard_view_read, scan_headers, source_system_columns},
	user_pairs,
};

fn guard_source_read(source: &ResolvedObject, rx: &mut Transaction<'_>, ctx: &QueryContext) -> Result<(), ValueError> {
	reifydb_assertions! {
		assert!(
			!matches!(source, ResolvedObject::DeferredView(_) | ResolvedObject::TransactionalView(_)),
			"physical planning must fold view kinds into ResolvedObject::View before row lookup, otherwise guard_view_read silently no-ops here"
		);
	}
	if let ResolvedObject::View(view) = source {
		guard_view_read(view, rx, &ctx.services)?;
	}
	Ok(())
}

fn build_headers_and_storage_types(
	source: &ResolvedObject,
	system_columns: &[SystemColumn],
) -> Result<(ColumnHeaders, Vec<ValueType>), ValueError> {
	let columns = match source {
		ResolvedObject::Table(table) => table.columns(),
		ResolvedObject::View(view) => view.columns(),
		ResolvedObject::RingBuffer(rb) => rb.columns(),
		_ => {
			unreachable!("Row lookup not supported for this source type");
		}
	};

	let storage_types = columns.iter().map(|c| c.constraint.get_type()).collect::<Vec<_>>();

	let headers = scan_headers(columns.iter().map(|col| col.name.as_str()), system_columns);

	Ok((headers, storage_types))
}

fn last_row_number(rx: &mut Transaction<'_>, storage: StorageId) -> Result<Option<u64>, ValueError> {
	let mut rows = rx.range(RowKeyRange::storage_scan(storage), RangeScope::All, 1)?;
	match rows.next().transpose()? {
		None => Ok(None),
		Some(row) => match row.key {
			TaggedKey::Row(key) => Ok(Some(key.row.0)),
			other => internal_err!("row range scan met a non row key {:?}", other),
		},
	}
}

fn get_object_id(source: &ResolvedObject) -> Result<StorageId, ValueError> {
	match source {
		ResolvedObject::Table(table) => Ok(table.def().id.into()),
		ResolvedObject::View(view) => Ok(view.def().storage_id()),
		ResolvedObject::RingBuffer(rb) => Ok(rb.def().id.into()),
		_ => internal_err!("Row lookup not supported for this source type"),
	}
}

fn columns_from_object(source: &ResolvedObject) -> Result<RecordBatch, ValueError> {
	Ok(match source {
		ResolvedObject::Table(table) => empty_for(table.columns())?,
		ResolvedObject::View(view) => empty_for(view.columns())?,
		ResolvedObject::RingBuffer(rb) => empty_for(rb.columns())?,
		_ => empty_batch(),
	})
}

fn lookup_dictionaries(
	source: &ResolvedObject,
	rx: &mut Transaction<'_>,
	ctx: &QueryContext,
) -> Result<Vec<Option<(Dictionary, ValueType)>>, ValueError> {
	let columns = match source {
		ResolvedObject::Table(table) => table.columns(),
		ResolvedObject::View(view) => view.columns(),
		ResolvedObject::RingBuffer(rb) => rb.columns(),
		_ => return Ok(Vec::new()),
	};
	let mut dictionaries = Vec::with_capacity(columns.len());
	for column in columns {
		dictionaries.push(match column.dictionary_id {
			Some(id) => ctx
				.services
				.catalog
				.find_dictionary(rx, id)?
				.map(|dictionary| (dictionary, column.constraint.get_type())),
			None => None,
		});
	}
	Ok(dictionaries)
}

fn storage_columns(
	source: &ResolvedObject,
	dictionaries: &[Option<(Dictionary, ValueType)>],
) -> Result<RecordBatch, ValueError> {
	batch(user_pairs(&columns_from_object(source)?)
		.into_iter()
		.enumerate()
		.map(|(index, (field, array))| match dictionaries.get(index).and_then(Option::as_ref) {
			Some(_) => ColumnBuilder::with_capacity(ValueType::DictionaryId, 0).finish(field.name()),
			None => (field, array),
		})
		.collect())
}

fn lookup_system_columns(source: &ResolvedObject) -> Vec<SystemColumn> {
	match source {
		ResolvedObject::Table(table) => {
			source_system_columns(false, table.def().time != TimeSource::None, true, false)
		}
		ResolvedObject::View(view) => source_system_columns(
			false,
			true,
			false,
			view.def().storage_kind() == ViewStorageKind::RingBuffer,
		),
		ResolvedObject::RingBuffer(rb) => {
			source_system_columns(false, rb.def().time != TimeSource::None, false, true)
		}
		_ => Vec::new(),
	}
}

fn empty_lookup(source: &ResolvedObject, system_columns: &[SystemColumn]) -> Result<RecordBatch, ValueError> {
	empty_scan(user_pairs(&columns_from_object(source)?), system_columns)
}

fn with_commit_versions(
	columns: RecordBatch,
	system_columns: &[SystemColumn],
	commit_versions: Vec<u64>,
) -> Result<RecordBatch, ValueError> {
	if !system_columns.contains(&SystemColumn::CommitVersion) {
		return Ok(columns);
	}
	with_system_column(columns, SystemColumn::CommitVersion, Arc::new(UInt64Array::from(commit_versions)))
}

pub(crate) fn choose_row_lookup(
	predicate: &RowKeyPredicate,
	layout: ScanLayout,
	symbols: &SymbolTable,
) -> Option<RowPredicate> {
	match layout {
		ScanLayout::Row => resolve_row_keys(predicate, symbols),
		ScanLayout::Column => None,
	}
}

fn resolve_row_keys(predicate: &RowKeyPredicate, symbols: &SymbolTable) -> Option<RowPredicate> {
	match predicate {
		RowKeyPredicate::Point(key) => resolve_row_key(key, symbols).map(RowPredicate::Point),
		RowKeyPredicate::List(keys) => keys
			.iter()
			.map(|key| resolve_row_key(key, symbols))
			.collect::<Option<Vec<_>>>()
			.map(RowPredicate::List),
		RowKeyPredicate::Range {
			start,
			end,
		} => {
			let start = resolve_row_key(start, symbols)?;
			let end = resolve_row_key(end, symbols)?;
			(start <= end).then_some(RowPredicate::Range {
				start,
				end,
			})
		}
	}
}

fn resolve_row_key(key: &RqlRowKey, symbols: &SymbolTable) -> Option<u64> {
	let variable = match key {
		RqlRowKey::Constant(row_number) => return Some(*row_number),
		RqlRowKey::Variable(variable) => variable,
	};
	let Some(Variable::Columns {
		batch,
	}) = symbols.get(variable.name())
	else {
		return None;
	};
	if !is_scalar(batch) {
		return None;
	}
	match scalar_value(batch).ok()? {
		Value::Uint8(v) => Some(u64::from(v)),
		Value::Uint16(v) => Some(u64::from(v)),
		Value::Uint32(v) => Some(u64::from(v)),
		Value::Uint64(v) => Some(v),
		Value::Uint128(v) => u64::try_from(v).ok(),
		Value::Int8(v) => u64::try_from(v).ok(),
		Value::Int16(v) => u64::try_from(v).ok(),
		Value::Int32(v) => u64::try_from(v).ok(),
		Value::Int64(v) => u64::try_from(v).ok(),
		Value::Int128(v) => u64::try_from(v).ok(),
		_ => None,
	}
}

#[cfg(test)]
mod tests;
