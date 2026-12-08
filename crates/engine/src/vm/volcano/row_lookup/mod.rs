// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod list;
pub(crate) mod point;
pub(crate) mod range;

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{column::Column, storage::StorageId, view::ViewStorageKind},
		resolved::object::ResolvedObject,
	},
	internal_err,
	key::{any::TaggedKey, row::RowKeyRange},
	value::batch::scalar::{is_scalar, scalar_value},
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
	value::{Value, row_number::RowNumber, system_columns::SystemColumn},
};

use crate::vm::volcano::{
	query::QueryContext,
	scan::{
		guard_view_read, source_system_columns,
		stored::{
			Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries,
			system_stamps,
		},
	},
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

fn source_columns(source: &ResolvedObject) -> Result<&[Column], ValueError> {
	match source {
		ResolvedObject::Table(table) => Ok(table.columns()),
		ResolvedObject::View(view) => Ok(view.columns()),
		ResolvedObject::RingBuffer(rb) => Ok(rb.columns()),
		_ => internal_err!("Row lookup not supported for this source type"),
	}
}

fn lookup_rows(
	source: &ResolvedObject,
	ctx: &QueryContext,
	rx: &mut Transaction<'_>,
) -> Result<(StoredRows, Vec<SystemColumn>), ValueError> {
	guard_source_read(source, rx, ctx)?;
	let system_columns = lookup_system_columns(source);
	let columns = source_columns(source)?;
	let dictionaries = find_dictionaries(columns, ctx, rx)?;
	let mut entries = stored_entries(columns, 0, stored_reads(columns, dictionaries))?;
	entries.extend(system_entries(&system_columns));
	let stored = StoredRows::new(format!("row lookup on {}", source.name()), entries)?;
	Ok((stored, system_columns))
}

fn fetched(
	system_columns: &[SystemColumn],
	bytes: EncodedBytes,
	row_number: RowNumber,
	commit_version: u64,
) -> Result<Fetched, ValueError> {
	Ok(Fetched {
		bytes,
		row_number,
		stamps: system_stamps(system_columns, row_number, None, Some(commit_version))?,
	})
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
