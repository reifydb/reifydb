// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_compiler::nodes::security::CreateRoleNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_role(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateRoleNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	services.catalog.create_role(txn, name)?;

	result_rows(&["role", "created"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}
