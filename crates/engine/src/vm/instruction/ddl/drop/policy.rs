// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::DropPolicyNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_policy(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropPolicyNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let policy = services
		.catalog
		.find_policy_by_name(&mut Transaction::Admin(&mut *txn), name)?
		.filter(|policy| policy.target_type.as_str() == plan.target_type);

	match policy {
		Some(policy) => {
			services.catalog.drop_policy(txn, policy.id)?;
			result_rows(
				&["policy", "dropped"],
				vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]],
			)
		}
		None => {
			if plan.if_exists {
				result_rows(
					&["policy", "dropped"],
					vec![vec![Value::Utf8(name.to_string()), Value::Bool(false)]],
				)
			} else {
				Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Policy,
					namespace: "system".to_string(),
					name: name.to_string(),
					fragment: plan.name.clone(),
				}
				.into())
			}
		}
	}
}
