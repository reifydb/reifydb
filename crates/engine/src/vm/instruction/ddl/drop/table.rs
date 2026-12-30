// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::kind::CatalogObjectKind;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropTableNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::{
	Target, find_connector_dependents, find_flow_dependents, find_relationship_dependents, reads_table,
	refuse_if_in_use,
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_table(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropTableNode,
) -> Result<Variable, ValueError> {
	let Some(table_id) = plan.table_id else {
		return result_rows(
			&["namespace", "table", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.table_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_table(&mut Transaction::Admin(txn), table_id)?;

	let dags = services.catalog.list_flow_dags_asc(&mut Transaction::Admin(txn))?;
	let flows = services.catalog.list_flows_all(&mut Transaction::Admin(txn))?;
	let mut dependents = find_flow_dependents(&services.catalog, txn, &dags, &flows, |operator| {
		reads_table(operator, table_id)
	})?;
	dependents.extend(find_relationship_dependents(&services.catalog, txn, |relationship| {
		relationship.joins(table_id)
	})?);
	dependents.extend(find_connector_dependents(&services.catalog, txn, |connection| {
		connection.namespace == def.namespace && connection.name == def.name
	})?);
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::Table,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.table_name),
			fragment: &plan.table_name,
		},
		dependents,
	)?;

	services.catalog.drop_table(txn, def)?;

	result_rows(
		&["namespace", "table", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.table_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
