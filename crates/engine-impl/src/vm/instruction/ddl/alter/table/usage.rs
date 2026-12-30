// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::catalog::{column::Column, table::Table};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::{
	instruction::ddl::drop::dependent::{
		Target, find_flow_dependents, find_relationship_dependents, reads_table, refuse_if_in_use,
	},
	services::Services,
};

pub(crate) fn refuse_if_table_is_read(
	services: &Services,
	txn: &mut AdminTransaction,
	table: &Table,
	namespace_name: &str,
	fragment: &Fragment,
) -> Result<(), ValueError> {
	let catalog = &services.catalog;
	let dags = catalog.list_flow_dags_asc(&mut Transaction::Admin(&mut *txn))?;
	let flows = catalog.list_flows_all(&mut Transaction::Admin(&mut *txn))?;
	let readers = find_flow_dependents(catalog, txn, &dags, &flows, |operator| reads_table(operator, table.id))?;
	if readers.is_empty() {
		return Ok(());
	}
	Err(CatalogError::TableAlterInUse {
		namespace: namespace_name.to_string(),
		table: table.name.clone(),
		dependents: readers.join(", "),
		fragment: fragment.clone(),
	}
	.into())
}

pub(crate) fn refuse_if_column_in_use(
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
	let column_name = Some(column);
	let target = Target {
		kind: CatalogObjectKind::Column,
		namespace: namespace_name,
		name: column_name,
		fragment: column,
	};
	refuse_if_in_use(target, dependents)
}

pub(crate) fn find_column<'a>(table: &'a Table, name: &str) -> Option<&'a Column> {
	table.columns.iter().find(|existing| existing.name == name)
}

fn list_table_uses(
	services: &Services,
	transaction: &mut AdminTransaction,
	table: &Table,
	dropped: &Column,
) -> Result<Vec<String>, ValueError> {
	let mut uses = Vec::new();
	if table.partition_by.iter().any(|declared| declared.name == dropped.name) {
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
