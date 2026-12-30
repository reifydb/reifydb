// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::kind::CatalogObjectKind;
use reifydb_model::interface::catalog::sumtype::SumTypeKind;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropSumTypeNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, constraint::Constraint},
};

use super::dependent::{
	Target, find_column_dependents, find_handler_dependents, find_series_dependents, refuse_if_in_use,
};
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_sumtype(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropSumTypeNode,
) -> Result<Variable, ValueError> {
	let Some(sumtype_id) = plan.sumtype_id else {
		return result_rows(
			&["namespace", "enum", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.sumtype_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_sumtype(&mut Transaction::Admin(txn), sumtype_id)?;

	let columns = services.catalog.list_columns_all(&mut Transaction::Admin(txn))?;
	let mut dependents = find_column_dependents(&services.catalog, txn, &columns, |info| {
		if let Some(Constraint::SumType(id)) = info.column.constraint.constraint()
			&& *id == sumtype_id
		{
			return Some(String::new());
		}
		None
	})?;
	dependents.extend(find_series_dependents(&services.catalog, txn, |series| series.tag == Some(sumtype_id))?);
	dependents.extend(find_handler_dependents(&services.catalog, txn, |event| event.sumtype == sumtype_id)?);
	let kind = match def.kind {
		SumTypeKind::Event => CatalogObjectKind::Event,
		SumTypeKind::Enum => CatalogObjectKind::Enum,
	};
	refuse_if_in_use(
		Target {
			kind,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.sumtype_name),
			fragment: &plan.sumtype_name,
		},
		dependents,
	)?;

	services.catalog.drop_sumtype(txn, def)?;

	result_rows(
		&["namespace", "enum", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.sumtype_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
