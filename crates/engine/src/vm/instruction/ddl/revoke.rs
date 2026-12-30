// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::RevokeNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn revoke(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: RevokeNode,
) -> Result<Variable, ValueError> {
	let role_name = plan.role.text();
	let user_name = plan.user.text();

	let role = services.catalog.get_role_by_name(&mut Transaction::Admin(&mut *txn), role_name)?;
	let identity = services.catalog.get_identity_by_name(&mut Transaction::Admin(&mut *txn), user_name)?;

	if !services.catalog.revoke_role(txn, identity.id, role.id)? {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Grant,
			namespace: user_name.to_string(),
			name: role_name.to_string(),
			fragment: plan.role.clone(),
		}
		.into());
	}

	result_rows(
		&["role", "identity", "revoked"],
		vec![vec![Value::Utf8(role_name.to_string()), Value::Utf8(user_name.to_string()), Value::Bool(true)]],
	)
}
