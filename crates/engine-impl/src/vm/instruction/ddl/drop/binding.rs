// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropBindingNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_binding(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropBindingNode,
) -> Result<Variable, ValueError> {
	let binding = services.catalog.find_binding_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.name.text(),
	)?;

	let Some(binding) = binding else {
		if plan.if_exists {
			return result_rows(
				&["namespace", "binding", "dropped"],
				vec![vec![
					Value::Utf8(plan.namespace.name().to_string()),
					Value::Utf8(plan.name.text().to_string()),
					Value::Bool(false),
				]],
			);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Binding,
			namespace: plan.namespace.name().to_string(),
			name: plan.name.text().to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	services.catalog.drop_binding(txn, binding.id)?;

	result_rows(
		&["namespace", "binding", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
