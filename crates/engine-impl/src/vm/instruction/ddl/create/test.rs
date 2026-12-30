// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::test::TestToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateTestNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_test(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateTestNode,
) -> Result<Variable, ValueError> {
	let test = services.catalog.create_test(
		txn,
		TestToCreate {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			cases: plan.cases,
			body: plan.body_source,
		},
	)?;

	result_rows(&["test", "created"], vec![vec![Value::Utf8(test.name), Value::Bool(true)]])
}
