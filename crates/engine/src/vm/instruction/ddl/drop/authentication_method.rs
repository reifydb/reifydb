// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::DropAuthenticationMethodNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_authentication_method(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropAuthenticationMethodNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let Some(method) =
		services.catalog.find_authentication_method_by_name(&mut Transaction::Admin(&mut *txn), name)?
	else {
		if plan.if_exists {
			return result_rows(
				&["method", "dropped"],
				vec![vec![Value::Utf8(name.to_string()), Value::Bool(false)]],
			);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::AuthenticationMethod,
			namespace: "system".to_string(),
			name: name.to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	let credentials =
		services.catalog.list_authentications_by_method(&mut Transaction::Admin(&mut *txn), name)?.len();
	if credentials > 0 {
		return Err(CatalogError::AuthenticationMethodInUse {
			method: name.to_string(),
			credentials,
		}
		.into());
	}

	services.catalog.drop_authentication_method(txn, method.id)?;

	result_rows(&["method", "dropped"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}
