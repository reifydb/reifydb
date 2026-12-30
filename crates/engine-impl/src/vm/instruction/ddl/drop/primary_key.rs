// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_flow::writer::primary_key::get_primary_key;
use reifydb_model::{
	error::diagnostic::catalog::table_not_found,
	interface::catalog::id::{
		index::{IndexId, PrimaryKeyId},
		object::TableId,
	},
	key::catalog::index::IndexEntryKey,
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropPrimaryKeyNode;
use reifydb_transaction_api::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, return_error, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_primary_key(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropPrimaryKeyNode,
) -> Result<Variable, ValueError> {
	let catalog = &services.catalog;
	let namespace = plan.namespace.name();
	let name = plan.table.text();
	let Some(table) = catalog.find_table_by_name(&mut Transaction::Admin(txn), plan.namespace.id(), name)? else {
		return_error!(table_not_found(plan.table.clone(), namespace, name));
	};

	let primary_key = get_primary_key(catalog, &mut Transaction::Admin(&mut *txn), &table)?;
	if primary_key.is_none() && !plan.if_exists {
		return Err(CatalogError::PrimaryKeyNotFound {
			namespace: namespace.to_string(),
			table: table.name,
			fragment: plan.table,
		}
		.into());
	}

	let dropped = primary_key.is_some();
	if let Some(primary_key) = primary_key {
		remove_entries(txn, table.id, primary_key.id)?;
		catalog.drop_table_primary_key(txn, table.id, primary_key)?;
	}

	result_rows(
		&["namespace", "table", "dropped"],
		vec![vec![Value::Utf8(namespace.to_string()), Value::Utf8(name.to_string()), Value::Bool(dropped)]],
	)
}

fn remove_entries(txn: &mut AdminTransaction, table: TableId, primary_key: PrimaryKeyId) -> Result<(), ValueError> {
	let range = IndexEntryKey::index_range(table, IndexId::primary(primary_key));
	let entries = txn
		.range(range, RangeScope::All, 1024)?
		.map(|entry| Ok((entry?.key, None)))
		.collect::<Result<Vec<_>, ValueError>>()?;
	txn.remove(entries)
}
