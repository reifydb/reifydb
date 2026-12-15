// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice};

use reifydb_catalog::{catalog::table::TableColumnToCreate, error::CatalogObjectKind};
use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	table::EncodedTableRow,
};
use reifydb_core::{
	interface::catalog::{column::Column, id::object::ViewId, object::ObjectId, table::Table},
	internal_error,
	key::{
		any::TaggedKey,
		partition::PartitionKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	partition::partition_of,
};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::create::{AlterTableAction, AlterTableNode};
use reifydb_transaction::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::Constraint,
		partition::Partition,
		row_number::RowNumber,
		value_type::{ValueType, interned::TypeRef},
	},
};

use crate::{
	transaction::operation::{
		dictionary::DictionaryOperations,
		table::{TableOperations, load_stored_shape},
	},
	vm::{
		instruction::{
			ddl::drop::dependent::{
				Target, find_flow_dependents, find_relationship_dependents, reads_table,
				refuse_if_in_use,
			},
			dml::primary_key::{PrimaryKeyIndex, get_primary_key},
			result::result_rows,
		},
		services::Services,
	},
};

const PARTITION_PAGE: usize = 1024;
const RESHAPE_PAGE: usize = 1024;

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
		let name = column.name.text().to_string();
		self.services.catalog.add_table_column(transaction, self.table.id, column, self.namespace)?;
		Ok(("ADD COLUMN", Value::Utf8(name)))
	}

	fn drop_column(&self, transaction: &mut AdminTransaction, column: &Fragment) -> Result<Outcome, ValueError> {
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
		values: &[(String, String)],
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
		values: &[(String, String)],
	) -> Result<Outcome, ValueError> {
		let partition = self.resolve_partition(transaction, values)?;
		let dropped = self.remove_partition_rows(transaction, partition)?;
		let details = Value::Uint64(dropped);
		Ok(("TRUNCATE PARTITION", details))
	}

	fn resolve_partition(
		&self,
		transaction: &mut AdminTransaction,
		values: &[(String, String)],
	) -> Result<Option<Partition>, ValueError> {
		let table = self.table;
		if table.partition_by.is_empty() {
			return Err(internal_error!("table {} is not partitioned", self.name));
		}
		let bound = BoundPartition {
			services: self.services,
			table,
			values,
		};
		let mut part_values = Vec::with_capacity(table.partition_by.len());
		let mut interned = true;
		for name in &table.partition_by {
			match bound.resolve_column(transaction, name)? {
				Some(value) => part_values.push(value),
				None => interned = false,
			}
		}
		interned.then(|| partition_of(&table.columns, &table.partition_by, &part_values)).transpose()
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
		self.unindex_rows(transaction, &scanned.rows)?;
		let partitions = vec![partition; scanned.ids.len()];
		transaction.remove_from_table(
			&self.services.catalog,
			self.table,
			&scanned.ids,
			&partitions,
			&scanned.rows,
		)?;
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

struct BoundPartition<'a> {
	services: &'a Services,
	table: &'a Table,
	values: &'a [(String, String)],
}

impl BoundPartition<'_> {
	fn resolve_column(&self, transaction: &mut AdminTransaction, name: &str) -> Result<Option<Value>, ValueError> {
		let Some((_, text)) = self.values.iter().find(|(bound, _)| bound == name) else {
			return Err(internal_error!("DROP PARTITION must bind partition column {}", name));
		};
		let column = self.table.columns.iter().find(|column| column.name == name);
		let is_utf8 = column.map(|column| column.constraint.get_type()) == Some(ValueType::Utf8);
		if !is_utf8 {
			return Err(internal_error!(
				"DROP PARTITION currently supports only Utf8 partition columns (column {})",
				name
			));
		}
		let value = Value::Utf8(text.clone());
		let Some(dictionary_id) = column.and_then(|column| column.dictionary_id) else {
			return Ok(Some(value));
		};
		let dictionary = self
			.services
			.catalog
			.find_dictionary(&mut Transaction::Admin(transaction), dictionary_id)?
			.ok_or_else(|| {
				internal_error!("Dictionary {:?} not found for column {}", dictionary_id, name)
			})?;
		let entry = transaction.find_in_dictionary(&dictionary, slice::from_ref(&value))?.remove(0);
		Ok(entry.map(|entry_id| entry_id.to_value(TypeRef::UTF8)))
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

fn find_column_readers(
	services: &Services,
	txn: &mut AdminTransaction,
	table: &Table,
	column: &Column,
) -> Result<Vec<String>, ValueError> {
	let catalog = &services.catalog;
	let dags = catalog.list_flow_dags_asc(&mut Transaction::Admin(&mut *txn))?;
	let flows = catalog.list_flows_all(&mut Transaction::Admin(&mut *txn))?;
	let views = catalog.list_views_all(&mut Transaction::Admin(&mut *txn))?;
	let is_enum = matches!(column.constraint.constraint(), Some(Constraint::SumType(_)));
	let view_has_column = |id: ViewId, name: &str| {
		views.iter()
			.find(|view| view.id() == id)
			.is_none_or(|view| view.columns().iter().any(|existing| existing.name == name))
	};
	let readers: Vec<_> = dags
		.into_iter()
		.filter(|dag| is_enum || dag.uses_table_column(table.id, &column.name, view_has_column))
		.collect();
	find_flow_dependents(catalog, txn, &readers, &flows, |operator| reads_table(operator, table.id))
}

fn refuse_if_column_in_use(
	services: &Services,
	txn: &mut AdminTransaction,
	table: &Table,
	namespace_name: &str,
	column: &Fragment,
) -> Result<(), ValueError> {
	let name = column.text();
	let Some(dropped) = find_column(table, name) else {
		return Ok(());
	};
	let mut dependents = list_table_uses(services, txn, table, dropped)?;
	let relationships = list_column_relationships(services, txn, dropped)?;
	dependents.extend(relationships);
	let readers = find_column_readers(services, txn, table, dropped)?;
	dependents.extend(readers);
	let column_name = Some(column);
	let target = Target {
		kind: CatalogObjectKind::Column,
		namespace: namespace_name,
		name: column_name,
		fragment: column,
	};
	refuse_if_in_use(target, dependents)
}

fn find_column<'a>(table: &'a Table, name: &str) -> Option<&'a Column> {
	table.columns.iter().find(|existing| existing.name == name)
}

fn list_table_uses(
	services: &Services,
	transaction: &mut AdminTransaction,
	table: &Table,
	dropped: &Column,
) -> Result<Vec<String>, ValueError> {
	let mut uses = Vec::new();
	if table.partition_by.contains(&dropped.name) {
		uses.push("the partition of its table".to_string());
	}
	let primary_key = services.catalog.find_primary_key(&mut Transaction::Admin(transaction), table.id)?;
	if primary_key.is_some_and(|key| key.columns.iter().any(|member| member.id == dropped.id)) {
		uses.push("the primary key of its table".to_string());
	}
	if table.time.ts() == Some(dropped.name.as_str()) {
		uses.push("the event time of its table".to_string());
	}
	Ok(uses)
}

fn list_column_relationships(
	services: &Services,
	transaction: &mut AdminTransaction,
	dropped: &Column,
) -> Result<Vec<String>, ValueError> {
	find_relationship_dependents(&services.catalog, transaction, |relationship| {
		relationship.joins_column(dropped.id)
	})
}

fn reshape_rows(services: &Services, txn: &mut AdminTransaction, pre: &Table, post: &Table) -> Result<(), ValueError> {
	let shape = services.catalog.get_or_create_table_shape(&mut Transaction::Admin(txn), post)?;
	let sources = post
		.columns
		.iter()
		.map(|column| {
			pre.columns.iter().position(|before| before.id == column.id).ok_or_else(|| {
				internal_error!(
					"Column {} of table {} did not exist before the drop",
					column.name,
					post.name
				)
			})
		})
		.collect::<Result<Vec<usize>, ValueError>>()?;

	let mut stored: HashMap<RowShapeFingerprint, RowShape> = HashMap::new();
	let mut last: Option<TaggedKey> = None;
	loop {
		let range = if pre.partition_by.is_empty() {
			RowKey::full_scan(pre.id).resume_after(last.as_ref())
		} else {
			PartitionedRowKey::full_scan(pre.id).resume_after(last.as_ref())
		};
		let page: Vec<_> =
			txn.range(range, RangeScope::All, RESHAPE_PAGE)?.collect::<Result<Vec<_>, ValueError>>()?;
		let Some(tail) = page.last() else {
			break;
		};
		last = Some(tail.key.clone());
		let exhausted = page.len() < RESHAPE_PAGE;

		let mut entries = Vec::with_capacity(page.len());
		for entry in page {
			let old = EncodedTableRow::view(&entry.bytes);
			let fingerprint = old.fingerprint();
			if !stored.contains_key(&fingerprint) {
				let loaded = load_stored_shape(
					&services.catalog,
					&mut Transaction::Admin(txn),
					pre,
					fingerprint,
				)?;
				stored.insert(fingerprint, loaded);
			}
			let from = &stored[&fingerprint];
			let mut row = shape.allocate_table();
			for (index, &source) in sources.iter().enumerate() {
				if source < from.field_count() {
					shape.set_value(&mut row, index, &from.get_value(&entry.bytes, source));
				} else {
					shape.set_none(&mut row, index);
				}
			}
			row.set_timestamps(old.created_at(), old.updated_at());
			if let Some(time) = old.time() {
				row.set_time(time);
			}
			entries.push((entry.key, row.freeze_bytes()));
		}
		txn.set(entries)?;
		if exhausted {
			break;
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests;
