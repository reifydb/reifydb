// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_model::interface::catalog::policy::{PolicyOpToCreate, PolicyTargetType, PolicyToCreate};
use reifydb_policy::reject_body_scan;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::CreatePolicyNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_policy(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreatePolicyNode,
) -> Result<Variable, ValueError> {
	let target_type =
		PolicyTargetType::parse(&plan.target_type).ok_or_else(|| CatalogError::UnknownPolicyTargetType {
			text: plan.target_type.clone(),
		})?;

	for op in &plan.operations {
		reject_body_scan(
			services.compiler.as_ref(),
			&services.catalog,
			&mut Transaction::Admin(&mut *txn),
			&op.operation,
			&op.body_source,
		)?;
	}

	let operations = plan
		.operations
		.iter()
		.map(|op| PolicyOpToCreate {
			operation: op.operation.clone(),
			body_source: op.body_source.clone(),
		})
		.collect();

	let to_create = PolicyToCreate {
		name: plan.name.as_ref().map(|f| f.text().to_string()),
		target_type,
		target_namespace: plan.scope_namespace.as_ref().map(|f| f.text().to_string()),
		target_object: plan.scope_object.as_ref().map(|f| f.text().to_string()),
		operations,
	};

	let (def, _ops) = services.catalog.create_policy(txn, to_create)?;

	let display_name = def.name.unwrap_or_else(|| format!("policy_{}", def.id));

	result_rows(&["policy", "created"], vec![vec![Value::Utf8(display_name), Value::Bool(true)]])
}
