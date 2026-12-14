// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice};

use reifydb_catalog::error::CatalogObjectKind;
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

const RESHAPE_PAGE: usize = 1024;

pub(crate) fn execute_alter_table(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: AlterTableNode,
) -> Result<Variable, ValueError> {
	let namespace_id = plan.namespace.def().id();
	let namespace_name = plan.namespace.name().to_string();
	let table_name = plan.table.text().to_string();

	let table =
		services.catalog.get_table_by_name(&mut Transaction::Admin(txn), namespace_id, plan.table.clone())?;

	let (operation, details) = match plan.action {
		AlterTableAction::AddColumn {
			column,
		} => {
			let col_name = column.name.text().to_string();
			services.catalog.add_table_column(txn, table.id, column, &namespace_name)?;
			("ADD COLUMN", Value::Utf8(col_name))
		}
		AlterTableAction::DropColumn {
			column,
		} => {
			let col_name = column.text().to_string();
			refuse_if_column_in_use(services, txn, &table, &namespace_name, &column)?;
			let post = services.catalog.drop_table_column(txn, table.id, column.text(), &namespace_name)?;
			reshape_rows(services, txn, &table, &post)?;
			("DROP COLUMN", Value::Utf8(col_name))
		}
		AlterTableAction::RenameColumn {
			old_name,
			new_name,
		} => {
			let detail = format!("{} -> {}", old_name.text(), new_name.text());
			services.catalog.rename_table_column(
				txn,
				table.id,
				old_name.text(),
				new_name.text(),
				&namespace_name,
			)?;
			("RENAME COLUMN", Value::Utf8(detail))
		}
		AlterTableAction::DropPartition {
			values,
			remove_registry,
		} => {
			if table.partition_by.is_empty() {
				return Err(internal_error!("table {} is not partitioned", table_name));
			}

			let mut part_values = Vec::with_capacity(table.partition_by.len());
			let mut interned = true;
			for col_name in &table.partition_by {
				let Some((_, text)) = values.iter().find(|(c, _)| c == col_name) else {
					return Err(internal_error!(
						"DROP PARTITION must bind partition column {}",
						col_name
					));
				};
				let is_utf8 = table
					.columns
					.iter()
					.find(|c| &c.name == col_name)
					.map(|c| c.constraint.get_type()) == Some(ValueType::Utf8);
				if !is_utf8 {
					return Err(internal_error!(
						"DROP PARTITION currently supports only Utf8 partition columns (column {})",
						col_name
					));
				}
				let value = Value::Utf8(text.clone());
				match table.columns.iter().find(|c| &c.name == col_name).and_then(|c| c.dictionary_id) {
					Some(dict_id) => {
						let dictionary = services
							.catalog
							.find_dictionary(&mut Transaction::Admin(txn), dict_id)?
							.ok_or_else(|| {
								internal_error!(
									"Dictionary {:?} not found for column {}",
									dict_id,
									col_name
								)
							})?;
						match txn
							.find_in_dictionary(&dictionary, slice::from_ref(&value))?
							.remove(0)
						{
							Some(entry_id) => {
								part_values.push(entry_id.to_value(TypeRef::UTF8))
							}
							None => interned = false,
						}
					}
					None => part_values.push(value),
				}
			}

			let partition =
				interned.then(|| partition_of(&table.columns, &table.partition_by, &part_values));
			let object = ObjectId::Table(table.id);

			let mut ids: Vec<RowNumber> = Vec::new();
			let mut rows: Vec<EncodedBytes> = Vec::new();
			let mut last_key: Option<TaggedKey> = None;
			while let Some(partition) = partition {
				let batch: Vec<_> = txn
					.range(
						PartitionedRowKey::partition_scan_range(
							table.id,
							partition,
							last_key.as_ref(),
						),
						RangeScope::All,
						1024,
					)?
					.collect::<Result<Vec<_>, ValueError>>()?;
				if batch.is_empty() {
					break;
				}
				let n = batch.len();
				for entry in batch {
					if let TaggedKey::PartitionedRow(pk) = &entry.key {
						ids.push(pk.row);
						rows.push(entry.bytes.clone());
					}
					last_key = Some(entry.key.clone());
				}
				if n < 1024 {
					break;
				}
			}

			let dropped = ids.len() as u64;
			if let Some(partition) = partition
				&& !ids.is_empty()
			{
				let mut tx = Transaction::Admin(txn);
				if let Some(pk) = get_primary_key(&services.catalog, &mut tx, &table)? {
					let mut index = PrimaryKeyIndex::new(&pk);
					for row in &rows {
						index.remove(&services.catalog, &mut tx, &table, row)?;
					}
					index.write(&mut tx)?;
				}
				let partitions = vec![partition; ids.len()];
				txn.remove_from_table(&services.catalog, &table, &ids, &partitions, &rows)?;
			}
			if remove_registry {
				if let Some(partition) = partition {
					txn.remove(vec![(PartitionKey::new(object, partition).into(), None)])?;
				}
				("DROP PARTITION", Value::Uint64(dropped))
			} else {
				("TRUNCATE PARTITION", Value::Uint64(dropped))
			}
		}
	};

	result_rows(
		&["operation", "namespace", "table", "details"],
		vec![vec![
			Value::Utf8(operation.to_string()),
			Value::Utf8(namespace_name),
			Value::Utf8(table_name),
			details,
		]],
	)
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
	let Some(dropped) = table.columns.iter().find(|existing| existing.name == name) else {
		return Ok(());
	};
	let mut dependents = Vec::new();
	if table.partition_by.iter().any(|partition| partition == name) {
		dependents.push("the partition of its table".to_string());
	}
	let primary_key = services.catalog.find_primary_key(&mut Transaction::Admin(&mut *txn), table.id)?;
	if primary_key.is_some_and(|key| key.columns.iter().any(|member| member.id == dropped.id)) {
		dependents.push("the primary key of its table".to_string());
	}
	if table.time.ts() == Some(name) {
		dependents.push("the event time of its table".to_string());
	}
	dependents.extend(find_relationship_dependents(&services.catalog, txn, |relationship| {
		relationship.joins_column(dropped.id)
	})?);
	dependents.extend(find_column_readers(services, txn, table, dropped)?);
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::Column,
			namespace: namespace_name,
			name: Some(column),
			fragment: column,
		},
		dependents,
	)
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
