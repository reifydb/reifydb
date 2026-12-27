// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::catalog::{column::Column, id::object::ViewId, table::Table};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::Constraint};

use crate::vm::{
	instruction::ddl::drop::dependent::{
		Target, find_flow_dependents, find_relationship_dependents, reads_table, refuse_if_in_use,
	},
	services::Services,
};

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

pub(crate) fn refuse_if_column_is_read(
	services: &Services,
	txn: &mut AdminTransaction,
	table: &Table,
	column: &Fragment,
) -> Result<(), ValueError> {
	let Some(renamed) = find_column(table, column.text()) else {
		return Ok(());
	};
	let readers = find_column_readers(services, txn, table, renamed)?;
	if readers.is_empty() {
		return Ok(());
	}
	Err(CatalogError::ColumnRenameInUse {
		column: column.text().to_string(),
		dependents: readers.join(", "),
		fragment: column.clone(),
	}
	.into())
}
