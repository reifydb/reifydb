// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	error::diagnostic::{catalog::table_not_found, query::column_not_found},
	interface::catalog::{
		change::{CatalogTrackSeriesChangeOperations, CatalogTrackTableChangeOperations},
		object::ObjectId,
		table::Table,
	},
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateColumnPropertyNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, return_error, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_column_property(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateColumnPropertyNode,
) -> Result<Variable, ValueError> {
	let namespace_id = plan.namespace.def().id();
	let table_name = plan.table.text();

	let table = services.catalog.find_table_by_name(&mut Transaction::Admin(txn), namespace_id, table_name)?;

	if let Some(table) = table {
		let pre_table = table.clone();

		let column_name = plan.column.text();
		let Some(column) = services.catalog.find_column_by_name(
			&mut Transaction::Admin(txn),
			ObjectId::Table(table.id),
			column_name,
		)?
		else {
			return_error!(column_not_found(plan.column.clone()));
		};

		for property in &plan.properties {
			services.catalog.create_column_property(txn, column.id, property.clone())?;
		}

		if !plan.properties.is_empty() {
			let updated_columns =
				services.catalog.list_columns(&mut Transaction::Admin(txn), pre_table.id)?;
			let post_table = Table {
				columns: updated_columns,
				..pre_table.clone()
			};
			txn.track_table_updated(plan.namespace.name(), pre_table, post_table)?;
		}

		result_rows(
			&["operation", "namespace", "table", "column"],
			vec![vec![
				Value::Utf8("CREATE COLUMN PROPERTY".to_string()),
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(table.name),
				Value::Utf8(column.name),
			]],
		)
	} else {
		let Some(series) =
			services.catalog.find_series_by_name(&mut Transaction::Admin(txn), namespace_id, table_name)?
		else {
			return_error!(table_not_found(plan.table.clone(), plan.namespace.name(), table_name));
		};

		let pre_series = series.clone();

		let column_name = plan.column.text();
		let Some(column) = services.catalog.find_column_by_name(
			&mut Transaction::Admin(txn),
			ObjectId::Series(series.id),
			column_name,
		)?
		else {
			return_error!(column_not_found(plan.column.clone()));
		};

		for property in &plan.properties {
			services.catalog.create_column_property(txn, column.id, property.clone())?;
		}

		if !plan.properties.is_empty() {
			let post_series = services.catalog.get_series(&mut Transaction::Admin(txn), series.id)?;
			txn.track_series_updated(plan.namespace.name(), pre_series, post_series)?;
		}

		result_rows(
			&["operation", "namespace", "series", "column"],
			vec![vec![
				Value::Utf8("CREATE COLUMN PROPERTY".to_string()),
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(series.name),
				Value::Utf8(column.name),
			]],
		)
	}
}
