// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::policy::{PolicyOpToCreate, PolicyTargetType, PolicyToCreate};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::security::CreatePolicyNode;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_policy(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreatePolicyNode,
) -> Result<Variable, ValueError> {
	let target_type = match plan.target_type.as_str() {
		"table" => PolicyTargetType::Table,
		"column" => PolicyTargetType::Column,
		"namespace" => PolicyTargetType::Namespace,
		"procedure" => PolicyTargetType::Procedure,
		"function" => PolicyTargetType::Function,
		"ephemeral subscription" => PolicyTargetType::EphemeralSubscription,
		"series" => PolicyTargetType::Series,
		"dictionary" => PolicyTargetType::Dictionary,
		"session" => PolicyTargetType::Session,
		"feature" => PolicyTargetType::Feature,
		"view" => PolicyTargetType::View,
		"ringbuffer" => PolicyTargetType::RingBuffer,
		_ => PolicyTargetType::Table,
	};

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
