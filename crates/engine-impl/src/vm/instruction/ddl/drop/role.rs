// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::DropRoleNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_role(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropRoleNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let role = services.catalog.find_role_by_name(&mut Transaction::Admin(&mut *txn), name)?;

	match role {
		Some(role) => {
			services.catalog.drop_role(txn, role.id)?;
			result_rows(&["role", "dropped"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
		}
		None => {
			if plan.if_exists {
				result_rows(
					&["role", "dropped"],
					vec![vec![Value::Utf8(name.to_string()), Value::Bool(false)]],
				)
			} else {
				Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Role,
					namespace: "system".to_string(),
					name: name.to_string(),
					fragment: plan.name.clone(),
				}
				.into())
			}
		}
	}
}
