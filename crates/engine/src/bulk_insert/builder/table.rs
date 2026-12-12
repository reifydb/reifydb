// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::{namespace::Namespace, policy::PolicyTargetType, table::Table};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	bulk_insert::{
		TableInsertResult,
		builder::{
			ValidationMode, Writer,
			checks::{Checked, Checks, check_rows, enforce_write_policies, stamp},
		},
		storage::table::PendingTableInsert,
		validation::coerce_rows,
	},
	vm::instruction::dml::{
		columns::{fill_sequences, intern_dictionary_columns, sumtype_variant_tags},
		primary_key::{Violation, get_primary_key},
		table_insert::{EncodedTableRows, table_batch_partitions, write_table_rows},
		time::RowTime,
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
	let coerced = coerce_rows(&pending.rows, &table.columns, false, &table.name, &writer.coercer)?;
	let rows = pending.row_count();
	if rows == 0 {
		return Ok(empty_table_result(pending));
	}
	enforce_write_policies(
		writer,
		txn,
		&namespace,
		&table.name,
		PolicyTargetType::Table,
		&table.columns,
		&coerced.rows,
	)?;

	let variant_tags = sumtype_variant_tags(catalog, &mut Transaction::Command(txn), &table.columns)?;
	let Checked {
		mut cast,
		..
	} = check_rows::<V>(
		&Checks {
			namespace: namespace.name(),
			name: &table.name,
			columns: &table.columns,
			auto_increment: true,
			series: None,
			sumtype: None,
			time: &table.time,
			variant_tags: &variant_tags,
		},
		coerced,
	)?;
	intern_dictionary_columns(catalog, &mut Transaction::Command(txn), &table.columns, None, &mut cast)?;
	fill_sequences(catalog, &mut Transaction::Command(txn), &table.columns, table.id.into(), &mut cast)?;
	let mut encoded = EncodedTableRows {
		rows: (0..rows)
			.map(|row| {
				let mut builder = shape.allocate_table();
				cast.write(&shape, row, &mut builder);
				builder
			})
			.collect(),
		..EncodedTableRows::default()
	};
	let now = writer.now;
	let times = RowTime::new(&table.name, &table.time, &shape);
	for row in encoded.rows.iter_mut() {
		stamp(row, &times, now)?;
	}
	table_batch_partitions(&table, &cast, &mut encoded);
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
