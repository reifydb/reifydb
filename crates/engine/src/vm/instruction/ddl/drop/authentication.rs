// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::DropAuthenticationNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_authentication(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropAuthenticationNode,
) -> Result<Variable, ValueError> {
	let user_name = plan.user.text();
	let method = plan.method.text();

	let user = if plan.if_exists {
		match services.catalog.find_identity_by_name(&mut Transaction::Admin(&mut *txn), user_name)? {
			Some(u) => u,
			None => {
				return result_rows(
					&["user", "method", "dropped"],
					vec![vec![
						Value::Utf8(user_name.to_string()),
						Value::Utf8(method.to_string()),
						Value::Bool(false),
					]],
				);
			}
		}
	} else {
		services.catalog.get_identity_by_name(&mut Transaction::Admin(&mut *txn), user_name)?
	};

	let dropped = services.catalog.drop_authentication(txn, user.id, method)?;
	if !dropped && !plan.if_exists {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Credential,
			namespace: "system".to_string(),
			name: method.to_string(),
			fragment: plan.method.clone(),
		}
		.into());
	}

	result_rows(
		&["user", "method", "dropped"],
		vec![vec![Value::Utf8(user_name.to_string()), Value::Utf8(method.to_string()), Value::Bool(dropped)]],
	)
}
