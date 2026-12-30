// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropSourceNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_source(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropSourceNode,
) -> Result<Variable, ValueError> {
	let source = services.catalog.find_source_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.name.text(),
	)?;

	let Some(source) = source else {
		if plan.if_exists {
			return result_rows(
				&["namespace", "source", "dropped"],
				vec![vec![
					Value::Utf8(plan.namespace.name().to_string()),
					Value::Utf8(plan.name.text().to_string()),
					Value::Bool(false),
				]],
			);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Source,
			namespace: plan.namespace.name().to_string(),
			name: plan.name.text().to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	services.catalog.drop_source(txn, source)?;

	result_rows(
		&["namespace", "source", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
