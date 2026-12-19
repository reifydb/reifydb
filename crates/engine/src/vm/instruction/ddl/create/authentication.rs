// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_auth::error::AuthError;
use reifydb_catalog::error::CatalogError;
use reifydb_rql_compiler::nodes::security::CreateAuthenticationNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, identity::IdentityKind},
};

use crate::vm::{instruction::result::result_rows, services::Services};

const PASSWORD_METHOD: &str = "password";

pub(crate) fn create_authentication(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateAuthenticationNode,
) -> Result<Variable, ValueError> {
	let user_name = plan.user.text();
	let method = plan.method.text();

	let user = services.catalog.get_identity_by_name(&mut Transaction::Admin(&mut *txn), user_name)?;

	if user.resolved_kind() == IdentityKind::Service && method == PASSWORD_METHOD {
		return Err(CatalogError::IdentityKindInvalid {
			name: user_name.to_string(),
			reason: "a service cannot hold a password credential".to_string(),
			fragment: plan.user.clone(),
		}
		.into());
	}

	let provider = services.auth_registry.get(method).ok_or_else(|| {
		ValueError::from(AuthError::UnknownMethod {
			method: method.to_string(),
		})
	})?;

	let properties = provider.create(&services.runtime_context.rng, &plan.config)?;

	let token_value = properties.get("token").cloned();

	services.catalog.create_authentication(txn, user.id, method, properties)?;

	let mut names = vec!["user", "method", "created"];
	let mut row = vec![Value::Utf8(user_name.to_string()), Value::Utf8(method.to_string()), Value::Bool(true)];
	if let Some(token) = token_value {
		names.push("token");
		row.push(Value::Utf8(token));
	}

	result_rows(&names, vec![row])
}
