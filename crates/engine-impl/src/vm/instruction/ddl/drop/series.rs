// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::kind::CatalogObjectKind;
use reifydb_model::flow::operator::OperatorDef;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropSeriesNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::{
	Target, find_connector_dependents, find_flow_dependents, find_relationship_dependents, refuse_if_in_use,
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_series(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropSeriesNode,
) -> Result<Variable, ValueError> {
	let Some(series_id) = plan.series_id else {
		return result_rows(
			&["namespace", "series", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.series_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_series(&mut Transaction::Admin(txn), series_id)?;

	let dags = services.catalog.list_flow_dags_asc(&mut Transaction::Admin(txn))?;
	let flows = services.catalog.list_flows_all(&mut Transaction::Admin(txn))?;
	let mut dependents = find_flow_dependents(
		&services.catalog,
		txn,
		&dags,
		&flows,
		|node_type| matches!(node_type, OperatorDef::SourceSeries { series, .. } if *series == series_id),
	)?;
	dependents.extend(find_relationship_dependents(&services.catalog, txn, |relationship| {
		relationship.joins(series_id)
	})?);
	dependents.extend(find_connector_dependents(&services.catalog, txn, |connection| {
		connection.namespace == def.namespace && connection.name == def.name
	})?);
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::Series,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.series_name),
			fragment: &plan.series_name,
		},
		dependents,
	)?;

	services.catalog.drop_series(txn, def)?;

	result_rows(
		&["namespace", "series", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.series_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
