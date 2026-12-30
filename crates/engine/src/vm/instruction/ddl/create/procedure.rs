// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::{handler::HandlerToCreate, procedure::ProcedureToCreate};
use reifydb_model::interface::catalog::procedure::{RqlTrigger, RunAs};
use reifydb_policy::error::PolicyError;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateProcedureNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_procedure(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateProcedureNode,
) -> Result<Variable, ValueError> {
	if plan.run_as == RunAs::System && !txn.context().identity.current.is_privileged() {
		return Err(PolicyError::RunAsSystemDenied {
			procedure: format!("{}::{}", plan.namespace.name(), plan.name.text()),
			fragment: plan.name.clone(),
		}
		.into());
	}

	let is_handler = matches!(plan.trigger, RqlTrigger::Event { .. });

	let to_create = if plan.is_test {
		ProcedureToCreate::Test {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			params: plan.params,
			return_type: None,
			body: plan.body_source,
			run_as: plan.run_as,
		}
	} else {
		ProcedureToCreate::Rql {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			params: plan.params,
			return_type: None,
			body: plan.body_source,
			trigger: plan.trigger.clone(),
			run_as: plan.run_as,
		}
	};

	let procedure = services.catalog.create_procedure(txn, to_create)?;

	if is_handler {
		if let RqlTrigger::Event {
			variant,
		} = plan.trigger
		{
			services.catalog.create_handler(
				txn,
				HandlerToCreate {
					name: plan.name,
					namespace: plan.namespace.id(),
					variant,
					body_source: procedure.body().unwrap_or("").to_string(),
				},
			)?;
		}

		result_rows(
			&["namespace", "handler", "created"],
			vec![vec![
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(procedure.name().to_string()),
				Value::Bool(true),
			]],
		)
	} else {
		result_rows(
			&["procedure", "created"],
			vec![vec![Value::Utf8(procedure.name().to_string()), Value::Bool(true)]],
		)
	}
}
