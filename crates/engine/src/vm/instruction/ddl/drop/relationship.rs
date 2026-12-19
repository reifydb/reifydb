// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_compiler::nodes::drop::DropRelationshipNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_relationship(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropRelationshipNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text().to_string();

	match services.catalog.drop_relationship(txn, plan.namespace, plan.source_table, &name) {
		Ok(()) => result_rows(&["name", "dropped"], vec![vec![Value::Utf8(name), Value::Bool(true)]]),
		Err(e) if plan.if_exists && e.0.code == "CA_024" => {
			result_rows(&["name", "dropped"], vec![vec![Value::Utf8(name), Value::Bool(false)]])
		}
		Err(e) => Err(e),
	}
}
