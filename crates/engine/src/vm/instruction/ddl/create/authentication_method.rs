// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_catalog_api::error::CatalogError;
use reifydb_core::interface::auth::{AuthenticationProvider, MethodSettingError};
use reifydb_model::interface::catalog::authentication_method::AuthenticationMethodToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::CreateAuthenticationMethodNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_authentication_method(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateAuthenticationMethodNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();
	let provider = registered_provider(services, name)?;
	let properties = configure_method(provider, name, &plan.properties)?;
	check_promote_guest(provider, name, plan.promote_guest)?;

	let method_name = name.to_string();
	let method = AuthenticationMethodToCreate {
		name: method_name,
		ttl: plan.ttl,
		promote_guest: plan.promote_guest,
		properties,
	};
	services.catalog.create_authentication_method(txn, method)?;
	build_created_result(name)
}

fn build_created_result(name: &str) -> Result<Variable, ValueError> {
	result_rows(&["method", "created"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}

pub(crate) fn registered_provider<'a>(
	services: &'a Services,
	name: &str,
) -> Result<&'a dyn AuthenticationProvider, ValueError> {
	services.auth_registry.get(name).ok_or_else(|| {
		CatalogError::UnknownAuthenticationProvider {
			name: name.to_string(),
			registered: services.auth_registry.names().into_iter().map(str::to_string).collect(),
		}
		.into()
	})
}

pub(crate) fn configure_method(
	provider: &dyn AuthenticationProvider,
	name: &str,
	properties: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, ValueError> {
	provider.configure_method(properties).map_err(|err| {
		match err {
			MethodSettingError::Unknown {
				key,
			} => CatalogError::UnknownMethodSetting {
				method: name.to_string(),
				key,
			},
			MethodSettingError::Missing {
				key,
			} => CatalogError::MissingMethodSetting {
				method: name.to_string(),
				key,
			},
			MethodSettingError::HostSecretMissing {
				key,
			} => CatalogError::AuthenticationMethodHostSecretMissing {
				method: name.to_string(),
				key,
			},
		}
		.into()
	})
}

pub(crate) fn check_promote_guest(
	provider: &dyn AuthenticationProvider,
	name: &str,
	promote_guest: bool,
) -> Result<(), ValueError> {
	if promote_guest && !provider.can_promote_guest() {
		return Err(CatalogError::PromoteGuestNotAllowed {
			method: name.to_string(),
		}
		.into());
	}
	Ok(())
}
