// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::{column::Column, namespace::Namespace, policy::PolicyTargetType, table::Table};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::column_view::ColumnView};

use crate::{
	bulk_insert::{
		TableInsertResult,
		builder::{
			ValidationMode, Writer,
			checks::{Checks, check_rows, enforce_write_policies, stamp},
		},
		storage::table::PendingTableInsert,
		validation::coerce_columns,
	},
	vm::instruction::dml::{
		columns::{CastColumns, fill_sequences, intern_dictionary_columns, sumtype_variant_tags},
		primary_key::{Violation, get_primary_key},
		table_insert::{EncodedTableRows, table_batch_partitions, write_table_rows},
		time::{RowTime, populator_index},
	},
};

pub(crate) fn execute_table_insert<V: ValidationMode>(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending: &PendingTableInsert,
) -> Result<TableInsertResult, ValueError> {
	let catalog = writer.catalog;
	let (namespace, table) = resolve_table(catalog, txn, pending)?;
	let shape = catalog.get_or_create_table_shape(&mut Transaction::Command(txn), &table)?;
	let (columns, _) =
		coerce_columns(&pending.rows, &pending.batches, &table.columns, None, &table.name, &writer.coercer)?;
	let rows = pending.row_count();
	if rows == 0 {
		return Ok(empty_table_result(pending));
	}
	enforce_write_policies(writer, txn, &namespace, &table.name, PolicyTargetType::Table, &columns)?;

	let filled = auto_increment_rows(&table.columns, &columns)?;
	let variant_tags = sumtype_variant_tags(catalog, &mut Transaction::Command(txn), &table.columns)?;
	check_rows::<V>(
		&Checks {
			name: &table.name,
			columns: &table.columns,
			filled: &filled,
			series: None,
			time: &table.time,
			variant_tags: &variant_tags,
		},
		&columns,
		None,
		rows,
	)?;
	let fills = filled.into_iter().enumerate().filter(|(_, rows)| !rows.is_empty()).collect();
	let mut cast = [CastColumns::with_fills(columns, fills, rows)];
	intern_dictionary_columns(catalog, &mut Transaction::Command(txn), &table.columns, None, &mut cast)?;
	fill_sequences(catalog, &mut Transaction::Command(txn), &table.columns, table.id.into(), &mut cast)?;
	let mut encoded = EncodedTableRows {
		rows: (0..rows).map(|_| shape.allocate_table()).collect(),
		..EncodedTableRows::default()
	};
	cast[0].write(&shape, &mut encoded.rows)?;
	let now = writer.now;
	let times = RowTime::new(
		&table.name,
		&table.time,
		&shape,
		populator_index(&table.time, &shape).map(|index| cast[0].view(index)).transpose()?,
	);
	for (index, row) in encoded.rows.iter_mut().enumerate() {
		stamp(row, &times, index, now)?;
	}
	table_batch_partitions(&table, &cast[0], &mut encoded)?;
	write_table_rows(
		catalog,
		&mut Transaction::Command(txn),
		&table,
		&shape,
		&mut encoded,
		&Violation::BulkRow(&table.name),
	)?;
	Ok(TableInsertResult {
		namespace: pending.namespace.clone(),
		table: pending.table.clone(),
		inserted: rows as u64,
	})
}

fn auto_increment_rows(columns: &[Column], cast: &[(FieldRef, ArrayRef)]) -> Result<Vec<Vec<usize>>, ValueError> {
	columns.iter()
		.zip(cast)
		.map(|(column, cast)| {
			if !column.auto_increment {
				return Ok(Vec::new());
			}
			let view = ColumnView::try_from(cast)?;
			Ok((0..view.len()).filter(|&row| view.none_at(row)).collect())
		})
		.collect()
}

#[inline]
fn empty_table_result(pending: &PendingTableInsert) -> TableInsertResult {
	TableInsertResult {
		namespace: pending.namespace.clone(),
		table: pending.table.clone(),
		inserted: 0,
	}
}

pub(crate) fn resolve_namespace(
	catalog: &Catalog,
	txn: &mut CommandTransaction,
	name: &str,
) -> Result<Namespace, ValueError> {
	catalog.find_namespace_by_name(&mut Transaction::Command(txn), name)?.ok_or_else(|| {
		CatalogError::NotFound {
			kind: CatalogObjectKind::Namespace,
			namespace: name.to_string(),
			name: String::new(),
			fragment: Fragment::None,
		}
		.into()
	})
}

pub(crate) fn has_keyed_table(
	catalog: &Catalog,
	txn: &mut CommandTransaction,
	pending_tables: &[PendingTableInsert],
) -> Result<bool, ValueError> {
	for pending in pending_tables {
		let (_, table) = resolve_table(catalog, txn, pending)?;
		if get_primary_key(catalog, &mut Transaction::Command(txn), &table)?.is_some() {
			return Ok(true);
		}
	}
	Ok(false)
}

fn resolve_table(
	catalog: &Catalog,
	txn: &mut CommandTransaction,
	pending: &PendingTableInsert,
) -> Result<(Namespace, Table), ValueError> {
	let namespace = resolve_namespace(catalog, txn, &pending.namespace)?;
	let table = catalog
		.find_table_by_name(&mut Transaction::Command(txn), namespace.id(), &pending.table)?
		.ok_or_else(|| -> ValueError {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Table,
				namespace: pending.namespace.to_string(),
				name: pending.table.to_string(),
				fragment: Fragment::None,
			}
			.into()
		})?;
	Ok((namespace, table))
}
