// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{catalog::table::TableColumnToCreate, error::CatalogError};
use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_flow::writer::primary_key::{PrimaryKeyIndex, get_primary_key};
use reifydb_model::{
	interface::catalog::{object::ObjectId, table::Table},
	key::{
		any::TaggedKey,
		partition::PartitionKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	partition::layout::PartitionLayout,
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::{AlterTableAction, AlterTableNode};
use reifydb_transaction_api::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, partition::Partition, row_number::RowNumber},
};

use crate::{
	flow_sync::{load_flow_diff_need, sync_transactional_views},
	transaction::operation::table::TableOperations,
	vm::{
		instruction::{
			ddl::alter::table::{
				bound::BoundPartition,
				reshape::reshape_rows,
				usage::{find_column, refuse_if_column_in_use, refuse_if_table_is_read},
			},
			result::result_rows,
		},
		services::Services,
	},
};

mod bound;
mod reshape;
mod usage;

const PARTITION_PAGE: usize = 1024;

pub(crate) fn execute_alter_table(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: AlterTableNode,
) -> Result<Variable, ValueError> {
	let table = read_altered_table(services, txn, &plan)?;
	let namespace = plan.namespace.name();
	let name = plan.table.text();
	let alteration = TableAlteration {
		services,
		namespace,
		name,
		fragment: &plan.table,
		table: &table,
	};
	let outcome = alteration.apply(txn, plan.action)?;
	build_altered_result(namespace, name, outcome)
}

fn read_altered_table(
	services: &Services,
	transaction: &mut AdminTransaction,
	plan: &AlterTableNode,
) -> Result<Table, ValueError> {
	services.catalog.get_table_by_name(
		&mut Transaction::Admin(transaction),
		plan.namespace.def().id(),
		plan.table.clone(),
	)
}

fn build_altered_result(namespace: &str, table: &str, outcome: Outcome) -> Result<Variable, ValueError> {
	let (operation, details) = outcome;
	result_rows(
		&["operation", "namespace", "table", "details"],
		vec![vec![
			Value::Utf8(operation.to_string()),
			Value::Utf8(namespace.to_string()),
			Value::Utf8(table.to_string()),
			details,
		]],
	)
}

type Outcome = (&'static str, Value);

struct TableAlteration<'a> {
	services: &'a Services,
	namespace: &'a str,
	name: &'a str,
	fragment: &'a Fragment,
	table: &'a Table,
}

impl TableAlteration<'_> {
	fn apply(&self, transaction: &mut AdminTransaction, action: AlterTableAction) -> Result<Outcome, ValueError> {
		match action {
			AlterTableAction::AddColumn {
				column,
			} => self.add_column(transaction, column),
			AlterTableAction::DropColumn {
				column,
			} => self.drop_column(transaction, &column),
			AlterTableAction::RenameColumn {
				old_name,
				new_name,
			} => self.rename_column(transaction, &old_name, &new_name),
			AlterTableAction::DropPartition {
				values,
				remove_registry: true,
			} => self.drop_partition(transaction, &values),
			AlterTableAction::DropPartition {
				values,
				remove_registry: false,
			} => self.truncate_partition(transaction, &values),
		}
	}

	fn add_column(
		&self,
		transaction: &mut AdminTransaction,
		column: TableColumnToCreate,
	) -> Result<Outcome, ValueError> {
		self.refuse_if_read(transaction)?;
		self.refuse_required_on_rows(transaction, &column)?;
		let name = column.name.text().to_string();
		let post =
			self.services.catalog.add_table_column(transaction, self.table.id, column, self.namespace)?;
		reshape_rows(self.services, transaction, self.table, &post)?;
		Ok(("ADD COLUMN", Value::Utf8(name)))
	}

	fn refuse_if_read(&self, transaction: &mut AdminTransaction) -> Result<(), ValueError> {
		refuse_if_table_is_read(self.services, transaction, self.table, self.namespace, self.fragment)
	}

	fn refuse_required_on_rows(
		&self,
		transaction: &mut AdminTransaction,
		column: &TableColumnToCreate,
	) -> Result<(), ValueError> {
		let name = column.name.text();
		if column.constraint.is_optional() || find_column(self.table, name).is_some() {
			return Ok(());
		}
		if !self.has_rows(transaction)? {
			return Ok(());
		}
		Err(CatalogError::RequiredColumnOnRows {
			namespace: self.namespace.to_string(),
			table: self.name.to_string(),
			column: name.to_string(),
			ty: column.constraint.get_type(),
			fragment: column.fragment.clone(),
		}
		.into())
	}

	fn has_rows(&self, transaction: &mut AdminTransaction) -> Result<bool, ValueError> {
		let range = if self.table.partition_by.is_empty() {
			RowKey::full_scan(self.table.id)
		} else {
			PartitionedRowKey::full_scan(self.table.id)
		};
		let first = transaction.range(range, RangeScope::All, 1)?.next().transpose()?;
		Ok(first.is_some())
	}

	fn drop_column(&self, transaction: &mut AdminTransaction, column: &Fragment) -> Result<Outcome, ValueError> {
		self.refuse_if_read(transaction)?;
		refuse_if_column_in_use(self.services, transaction, self.table, self.namespace, column)?;
		let name = column.text();
		let post = self.services.catalog.drop_table_column(transaction, self.table.id, name, self.namespace)?;
		reshape_rows(self.services, transaction, self.table, &post)?;
		let dropped = name.to_string();
		let details = Value::Utf8(dropped);
		Ok(("DROP COLUMN", details))
	}

	fn rename_column(
		&self,
		transaction: &mut AdminTransaction,
		old_name: &Fragment,
		new_name: &Fragment,
	) -> Result<Outcome, ValueError> {
		self.refuse_if_read(transaction)?;
		self.services.catalog.rename_table_column(
			transaction,
			self.table.id,
			old_name.text(),
			new_name.text(),
			self.namespace,
		)?;
		Ok(("RENAME COLUMN", Value::Utf8(format!("{} -> {}", old_name.text(), new_name.text()))))
	}

	fn drop_partition(
		&self,
		transaction: &mut AdminTransaction,
		values: &[(Fragment, String)],
	) -> Result<Outcome, ValueError> {
		let partition = self.resolve_partition(transaction, values)?;
		let dropped = self.remove_partition_rows(transaction, partition.clone())?;
		self.remove_partition_registry(transaction, partition)?;
		let details = Value::Uint64(dropped);
		Ok(("DROP PARTITION", details))
	}

	fn truncate_partition(
		&self,
		transaction: &mut AdminTransaction,
		values: &[(Fragment, String)],
	) -> Result<Outcome, ValueError> {
		let partition = self.resolve_partition(transaction, values)?;
		let dropped = self.remove_partition_rows(transaction, partition)?;
		let details = Value::Uint64(dropped);
		Ok(("TRUNCATE PARTITION", details))
	}

	fn resolve_partition(
		&self,
		transaction: &mut AdminTransaction,
		values: &[(Fragment, String)],
	) -> Result<Option<Partition>, ValueError> {
		let table = self.table;
		let bound = BoundPartition {
			services: self.services,
			namespace: self.namespace,
			table,
			values,
		};
		bound.refuse_other_columns(self.fragment)?;
		let mut part_values = Vec::with_capacity(table.partition_by.len());
		let mut interned = true;
		for declared in &table.partition_by {
			match bound.resolve_column(transaction, declared)? {
				Some(value) => part_values.push(value),
				None => interned = false,
			}
		}
		interned.then(|| {
			PartitionLayout::of(&table.columns, &table.partition_by).partition_of_constants(&part_values)
		})
		.transpose()
	}

	fn remove_partition_rows(
		&self,
		transaction: &mut AdminTransaction,
		partition: Option<Partition>,
	) -> Result<u64, ValueError> {
		let Some(partition) = partition else {
			return Ok(0);
		};
		let scanned = self.scan_partition(transaction, partition.clone())?;
		if scanned.ids.is_empty() {
			return Ok(0);
		}
		load_flow_diff_need(&self.services.catalog, &mut Transaction::Admin(&mut *transaction))?;
		self.unindex_rows(transaction, &scanned.rows)?;
		let partitions = vec![partition; scanned.ids.len()];
		transaction.remove_from_table(
			self.namespace,
			&self.services.catalog,
			self.table,
			&scanned.ids,
			&partitions,
			&scanned.rows,
		)?;
		sync_transactional_views(self.services, Transaction::Admin(&mut *transaction))?;
		let dropped = scanned.count();
		Ok(dropped)
	}

	fn scan_partition(
		&self,
		transaction: &mut AdminTransaction,
		partition: Partition,
	) -> Result<ScannedRows, ValueError> {
		let mut scanned = ScannedRows::default();
		let mut last_key: Option<TaggedKey> = None;
		let id = self.table.id;
		loop {
			let range = PartitionedRowKey::partition_scan_range(id, partition.clone(), last_key.as_ref());
			let batch: Vec<_> = transaction
				.range(range, RangeScope::All, PARTITION_PAGE)?
				.collect::<Result<Vec<_>, ValueError>>()?;
			let exhausted = batch.len() < PARTITION_PAGE;
			for entry in batch {
				if let TaggedKey::PartitionedRow(key) = &entry.key {
					scanned.ids.push(key.row);
					scanned.rows.push(entry.bytes.clone());
				}
				last_key = Some(entry.key.clone());
			}
			if exhausted {
				break;
			}
		}
		Ok(scanned)
	}

	fn unindex_rows(&self, transaction: &mut AdminTransaction, rows: &[EncodedBytes]) -> Result<(), ValueError> {
		let catalog = &self.services.catalog;
		let mut transaction = Transaction::Admin(transaction);
		let Some(primary_key) = get_primary_key(catalog, &mut transaction, self.table)? else {
			return Ok(());
		};
		let mut index = PrimaryKeyIndex::new(&primary_key);
		for row in rows {
			index.remove(catalog, &mut transaction, self.table, row)?;
		}
		index.write(&mut transaction)
	}

	fn remove_partition_registry(
		&self,
		transaction: &mut AdminTransaction,
		partition: Option<Partition>,
	) -> Result<(), ValueError> {
		let Some(partition) = partition else {
			return Ok(());
		};
		let object = ObjectId::Table(self.table.id);
		transaction.remove(vec![(PartitionKey::new(object, partition).into(), None)])
	}
}

#[derive(Default)]
struct ScannedRows {
	ids: Vec<RowNumber>,
	rows: Vec<EncodedBytes>,
}

impl ScannedRows {
	fn count(&self) -> u64 {
		self.ids.len() as u64
	}
}

#[cfg(test)]
mod tests;
