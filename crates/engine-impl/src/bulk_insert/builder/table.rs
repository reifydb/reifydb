// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::Catalog,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_codec::row::{
	bytes::EncodedRowBuilder, shape::registered::RegisteredRowShape, table::EncodedTableRowBuilder,
};
use reifydb_engine_api::bulk_insert::{TableInsertResult, storage::table::PendingTableInsert};
use reifydb_flow::writer::primary_key::Violation;
use reifydb_model::{
	interface::catalog::{namespace::Namespace, policy::PolicyTargetType, table::Table},
	internal_error,
};
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	bulk_insert::{
		builder::{
			Writer,
			checks::{Checks, check_rows, enforce_write_policies, has_write_policies, stamp},
		},
		validation::{CoercedRows, coerce_rows},
	},
	vm::instruction::dml::{
		columns::{CastRows, fill_sequences, intern_dictionary_columns, sumtype_variant_tags},
		table_insert::{EncodedTableRows, table_batch_partitions, write_table_rows},
		time::RowTime,
	},
};

struct TableInsert<'a> {
	writer: &'a Writer<'a>,
	namespace: &'a Namespace,
	table: &'a Table,
	shape: &'a RegisteredRowShape,
}

pub(crate) fn execute_table_insert(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending: &PendingTableInsert,
) -> Result<TableInsertResult, ValueError> {
	let catalog = writer.catalog;
	let (namespace, table) = resolve_table(catalog, txn, pending)?;
	let mut transaction = Transaction::Command(txn);
	let shape = catalog.find_table_shape(&mut transaction, &table)?;
	let coerced = coerce_rows(&pending.rows, &table.columns, false, &table.name, &writer.coercer)?;
	let insert = TableInsert {
		writer,
		namespace: &namespace,
		table: &table,
		shape: &shape,
	};
	insert.insert_rows(txn, coerced)?;
	insert.insert_encoded(txn, &pending.encoded)?;
	let result = build_result(pending);
	Ok(result)
}

impl TableInsert<'_> {
	fn insert_encoded(
		&self,
		transaction: &mut CommandTransaction,
		rows: &[EncodedRowBuilder],
	) -> Result<(), ValueError> {
		if rows.is_empty() {
			return Ok(());
		}
		let table = self.table;
		if let Some(column) = table.columns.iter().find(|c| c.dictionary_id.is_some() || c.auto_increment) {
			return Err(internal_error!(
				"encoded insert into {} refused: column {} needs a dictionary or a sequence",
				table.name,
				column.name
			));
		}
		if !table.partition_by.is_empty() {
			return Err(internal_error!(
				"encoded insert into {} refused: the table is partitioned",
				table.name
			));
		}
		if has_write_policies(self.writer, transaction, self.namespace, &table.name, PolicyTargetType::Table)? {
			return Err(internal_error!(
				"encoded insert into {} refused: insert policies apply",
				table.name
			));
		}
		let shape_id = self.shape.id();
		let times = RowTime::new(&table.name, &table.time, self.shape);
		let mut encoded = EncodedTableRows::default();
		for (index, row) in rows.iter().enumerate() {
			let mut row = EncodedTableRowBuilder::wrap(row.clone());
			if row.shape_id() != shape_id {
				return Err(internal_error!(
					"encoded insert into {}: row {} was built for another shape",
					table.name,
					index
				));
			}
			stamp(&mut row, &times, self.writer.now)?;
			encoded.rows.push(row);
		}
		self.write(transaction, &mut encoded)
	}

	fn insert_rows(&self, transaction: &mut CommandTransaction, coerced: CoercedRows) -> Result<(), ValueError> {
		if coerced.rows.is_empty() {
			return Ok(());
		}
		let mut cast = self.check(transaction, coerced)?;
		self.fill(transaction, &mut cast)?;
		let mut encoded = self.encode(&cast)?;
		table_batch_partitions(
			self.writer.catalog,
			&mut Transaction::Command(transaction),
			self.table,
			&cast,
			&mut encoded,
		)?;
		self.write(transaction, &mut encoded)
	}

	fn check(&self, transaction: &mut CommandTransaction, coerced: CoercedRows) -> Result<CastRows, ValueError> {
		let table = self.table;
		enforce_write_policies(
			self.writer,
			transaction,
			self.namespace,
			&table.name,
			PolicyTargetType::Table,
			&table.columns,
			&coerced.rows,
		)?;
		let variant_tags = sumtype_variant_tags(
			self.writer.catalog,
			&mut Transaction::Command(transaction),
			&table.columns,
		)?;
		let checks = Checks {
			namespace: self.namespace.name(),
			name: &table.name,
			columns: &table.columns,
			auto_increment: true,
			series: None,
			sumtype: None,
			time: &table.time,
			variant_tags: &variant_tags,
		};
		let checked = check_rows(&checks, coerced)?;
		Ok(checked.cast)
	}

	fn fill(&self, transaction: &mut CommandTransaction, cast: &mut CastRows) -> Result<(), ValueError> {
		let catalog = self.writer.catalog;
		let table = self.table;
		let mut transaction = Transaction::Command(transaction);
		intern_dictionary_columns(catalog, &mut transaction, &table.columns, None, cast)?;
		fill_sequences(catalog, &mut transaction, &table.columns, table.id.into(), cast)
	}

	fn encode(&self, cast: &CastRows) -> Result<EncodedTableRows, ValueError> {
		let mut encoded = EncodedTableRows {
			rows: (0..cast.len())
				.map(|row| {
					let mut builder = self.shape.allocate_table();
					cast.write(self.shape, row, &mut builder)?;
					Ok(builder)
				})
				.collect::<Result<_, ValueError>>()?,
			..EncodedTableRows::default()
		};
		let times = RowTime::new(&self.table.name, &self.table.time, self.shape);
		for row in encoded.rows.iter_mut() {
			stamp(row, &times, self.writer.now)?;
		}
		Ok(encoded)
	}

	fn write(
		&self,
		transaction: &mut CommandTransaction,
		encoded: &mut EncodedTableRows,
	) -> Result<(), ValueError> {
		write_table_rows(
			self.writer.catalog,
			&mut Transaction::Command(transaction),
			self.namespace.name(),
			self.table,
			self.shape,
			encoded,
			&Violation::BulkRow(&self.table.name),
		)?;
		Ok(())
	}
}

#[inline]
fn build_result(pending: &PendingTableInsert) -> TableInsertResult {
	TableInsertResult {
		namespace: pending.namespace.clone(),
		table: pending.table.clone(),
		inserted: pending.row_count() as u64,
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

fn resolve_table(
	catalog: &Catalog,
	txn: &mut CommandTransaction,
	pending: &PendingTableInsert,
) -> Result<(Namespace, Table), ValueError> {
	let namespace = resolve_namespace(catalog, txn, &pending.namespace)?;
	let table = read_table(catalog, txn, &namespace, pending)?;
	Ok((namespace, table))
}

fn read_table(
	catalog: &Catalog,
	transaction: &mut CommandTransaction,
	namespace: &Namespace,
	pending: &PendingTableInsert,
) -> Result<Table, ValueError> {
	catalog.find_table_by_name(&mut Transaction::Command(transaction), namespace.id(), &pending.table)?.ok_or_else(
		|| -> ValueError {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Table,
				namespace: pending.namespace.to_string(),
				name: pending.table.to_string(),
				fragment: Fragment::None,
			}
			.into()
		},
	)
}
