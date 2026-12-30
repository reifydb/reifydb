// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_auth::error::AuthError;
use reifydb_catalog_api::error::CatalogError;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::security::CreateAuthenticationNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, identity::IdentityKind, value_type::ValueType},
};

use crate::vm::{
	instruction::{ddl::create::identity::evaluate_body_value, result::result_rows},
	services::Services,
};

const PASSWORD_METHOD: &str = "password";

pub(crate) fn create_authentication(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateAuthenticationNode,
	params: &Params,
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

	let config = evaluate_config(services, txn, &plan.config, params)?;
	let properties = provider.create(&services.runtime_context.rng, &config)?;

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

fn evaluate_config(
	services: &Services,
	txn: &AdminTransaction,
	config: &[(Fragment, Expression)],
	params: &Params,
) -> Result<HashMap<String, String>, ValueError> {
	let context = txn.context();
	let mut evaluated = HashMap::with_capacity(config.len());
	for (key, expression) in config {
		let value = evaluate_body_value(
			services,
			ValueType::Utf8,
			expression,
			params,
			context.identity.current,
			&context.statement,
		)?;
		let Value::Utf8(text) = value else {
			return Err(AuthError::CredentialValueNone {
				name: key.text().to_string(),
				fragment: key.clone(),
			}
			.into());
		};
		evaluated.insert(key.text().to_string(), text);
	}
	Ok(evaluated)
}
