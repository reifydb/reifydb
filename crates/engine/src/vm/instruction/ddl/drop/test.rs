// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_compiler::nodes::drop::DropTestNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_test(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropTestNode,
) -> Result<Variable, ValueError> {
	let Some(test_id) = plan.test_id else {
		return result_rows(
			&["namespace", "test", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.test_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	services.catalog.drop_test(txn, test_id)?;

	result_rows(
		&["namespace", "test", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.test_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
