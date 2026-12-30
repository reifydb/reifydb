// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropSinkNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_sink(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropSinkNode,
) -> Result<Variable, ValueError> {
	let sink = services.catalog.find_sink_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.name.text(),
	)?;

	let Some(sink) = sink else {
		if plan.if_exists {
			return result_rows(
				&["namespace", "sink", "dropped"],
				vec![vec![
					Value::Utf8(plan.namespace.name().to_string()),
					Value::Utf8(plan.name.text().to_string()),
					Value::Bool(false),
				]],
			);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Sink,
			namespace: plan.namespace.name().to_string(),
			name: plan.name.text().to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	services.catalog.drop_sink(txn, sink)?;

	result_rows(
		&["namespace", "sink", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
