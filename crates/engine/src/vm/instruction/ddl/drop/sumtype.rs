// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::drop::DropSumTypeNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, constraint::Constraint},
};

use super::dependent::find_column_dependents;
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
	let dependents = find_column_dependents(&services.catalog, txn, &columns, |info| {
		if let Some(Constraint::SumType(id)) = info.column.constraint.constraint()
			&& *id == sumtype_id
		{
			return Some(String::new());
		}
		None
	})?;
	if !dependents.is_empty() {
		let dependents_str = dependents.join(", ");
		return Err(CatalogError::InUse {
			kind: CatalogObjectKind::Enum,
			namespace: plan.namespace_name.text().to_string(),
			name: Some(plan.sumtype_name.text().to_string()),
			dependents: dependents_str,
			fragment: plan.sumtype_name.clone(),
		}
		.into());
	}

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
