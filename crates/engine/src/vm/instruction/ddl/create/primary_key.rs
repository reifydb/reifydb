// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_catalog_api::{catalog::primary_key::PrimaryKeyToCreate, error::CatalogError};
use reifydb_codec::row::{
	shape::{RowShape, id::RowShapeId},
	table::EncodedTableRow,
};
use reifydb_model::{
	error::diagnostic::{
		catalog::{primary_key_invalid_type, table_not_found},
		index::primary_key_violation,
		query::column_not_found,
	},
	interface::catalog::{id::index::IndexId, key::PrimaryKey, object::ObjectId, table::Table},
	key::{
		any::TaggedKey,
		catalog::index::IndexEntryKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	return_internal_error,
	value::index::encoded::EncodedIndexKey,
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreatePrimaryKeyNode;
use reifydb_transaction_api::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, constraint::Constraint, value_type::ValueType},
};

use crate::{
	transaction::operation::table::load_stored_shape,
	vm::{
		instruction::{
			dml::primary_key::{PrimaryKeyEncoder, get_primary_key, primary_key_index},
			result::result_rows,
		},
		services::Services,
	},
};

const INDEX_PAGE: usize = 1024;

pub(crate) fn create_primary_key(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreatePrimaryKeyNode,
) -> Result<Variable, ValueError> {
	let namespace_id = plan.namespace.def().id();
	let table_name = plan.table.text();

	let Some(table) =
		services.catalog.find_table_by_name(&mut Transaction::Admin(txn), namespace_id, table_name)?
	else {
		return_error!(table_not_found(plan.table.clone(), plan.namespace.name(), table_name));
	};

	if let Some(existing) = get_primary_key(&services.catalog, &mut Transaction::Admin(&mut *txn), &table)? {
		return Err(CatalogError::PrimaryKeyAlreadyExists {
			namespace: plan.namespace.name().to_string(),
			table: table.name,
			columns: existing.columns.into_iter().map(|column| column.name).collect(),
			fragment: plan.table,
		}
		.into());
	}

	let table_columns = services.catalog.list_columns(&mut Transaction::Admin(txn), table.id)?;

	let mut column_ids = Vec::new();
	for pk_column in &plan.columns {
		let column_name = pk_column.column.text();

		let tag_name = format!("{column_name}_tag");
		let Some(column) = table_columns.iter().find(|col| col.name == column_name).or_else(|| {
			table_columns.iter().find(|col| {
				col.name == tag_name
					&& matches!(col.constraint.constraint(), Some(Constraint::SumType(_)))
			})
		}) else {
			return_error!(column_not_found(pk_column.column.clone()));
		};

		if let Some(Constraint::SumType(id)) = column.constraint.constraint() {
			let sumtype = services.catalog.get_sumtype(&mut Transaction::Admin(txn), *id)?;
			let namespace =
				services.catalog.get_namespace(&mut Transaction::Admin(txn), sumtype.namespace)?;
			let ty = ValueType::enum_named(format!("{}::{}", namespace.name(), sumtype.name));
			return_error!(primary_key_invalid_type(pk_column.column.clone(), column_name, ty));
		}

		let ty = column.constraint.get_type();
		if column.dictionary_id.is_some()
			|| column.constraint.is_optional()
			|| matches!(
				ty,
				ValueType::Decimal { .. }
					| ValueType::Utf8 | ValueType::Blob | ValueType::Any
					| ValueType::List(_) | ValueType::Record(_)
					| ValueType::Tuple(_) | ValueType::Digest { .. }
			) {
			return_error!(primary_key_invalid_type(pk_column.column.clone(), &column.name, ty));
		}

		column_ids.push(column.id);
	}

	services.catalog.create_primary_key(
		txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids,
		},
	)?;
	let Some(created) = get_primary_key(&services.catalog, &mut Transaction::Admin(&mut *txn), &table)? else {
		return_internal_error!("Table {} has no primary key right after it was created", table.name);
	};
	index_stored_rows(services, txn, &table, &created, &plan.table)?;

	result_rows(
		&["operation", "namespace", "table"],
		vec![vec![
			Value::Utf8("CREATE PRIMARY KEY".to_string()),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(table.name),
		]],
	)
}

fn index_stored_rows(
	services: &Services,
	txn: &mut AdminTransaction,
	table: &Table,
	primary_key: &PrimaryKey,
	fragment: &Fragment,
) -> Result<(), ValueError> {
	let encoder = PrimaryKeyEncoder::new(primary_key, table)?;
	let mut shapes: HashMap<RowShapeId, RowShape> = HashMap::new();
	let mut last: Option<TaggedKey> = None;
	loop {
		let range = match table.partition_by.is_empty() {
			true => RowKey::full_scan(table.id).resume_after(last.as_ref()),
			false => PartitionedRowKey::full_scan(table.id).resume_after(last.as_ref()),
		};
		let page: Vec<_> = txn.range(range, RangeScope::All, INDEX_PAGE)?.collect::<Result<_, ValueError>>()?;
		let Some(tail) = page.last() else {
			return Ok(());
		};
		last = Some(tail.key.clone());

		let mut keys = Vec::with_capacity(page.len());
		let mut row_numbers = Vec::with_capacity(page.len());
		for entry in &page {
			let row_number = match &entry.key {
				TaggedKey::Row(key) => key.row,
				TaggedKey::PartitionedRow(key) => key.row,
				other => return_internal_error!(
					"Table {} holds a key {:?} in its rows",
					table.name,
					other
				),
			};
			let shape_id = EncodedTableRow::view(&entry.bytes).shape_id();
			if !shapes.contains_key(&shape_id) {
				let shape = load_stored_shape(
					&services.catalog,
					&mut Transaction::Admin(&mut *txn),
					table,
					shape_id,
				)?;
				shapes.insert(shape_id, shape);
			}
			keys.push(encoder.encode(&shapes[&shape_id], &entry.bytes));
			row_numbers.push(row_number);
		}
		refuse_repeated_keys(txn, table, primary_key, &keys, fragment)?;
		txn.set(primary_key_index(table, primary_key, keys, &row_numbers))?;
	}
}

fn refuse_repeated_keys(
	txn: &mut AdminTransaction,
	table: &Table,
	primary_key: &PrimaryKey,
	keys: &[EncodedIndexKey],
	fragment: &Fragment,
) -> Result<(), ValueError> {
	let mut seen = HashSet::with_capacity(keys.len());
	let repeats = keys.iter().any(|key| !seen.insert(key));
	let entries: Vec<TaggedKey> = keys
		.iter()
		.map(|key| IndexEntryKey::new(table.id, IndexId::primary(primary_key.id), key.clone()).into())
		.collect();
	if repeats || Transaction::Admin(txn).contains(&entries)?.contains(&true) {
		let columns = primary_key.columns.iter().map(|column| column.name.clone()).collect();
		return_error!(primary_key_violation(fragment.clone(), table.name.clone(), columns));
	}
	Ok(())
}
