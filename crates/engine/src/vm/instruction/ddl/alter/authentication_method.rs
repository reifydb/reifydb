// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_compiler::nodes::security::{AlterAuthenticationMethodNode, AlterMethodTtl};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{
	instruction::{
		ddl::create::authentication_method::{check_promote_guest, configure_method, registered_provider},
		result::result_rows,
	},
	services::Services,
};

pub(crate) fn alter_authentication_method(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: AlterAuthenticationMethodNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();
	let mut method =
		services.catalog.get_authentication_method_by_name(&mut Transaction::Admin(&mut *txn), name)?;
	let provider = registered_provider(services, name)?;

	let mut merged = method.properties.clone();
	merged.extend(plan.properties);
	method.properties = configure_method(provider, name, &merged)?;
	if let AlterMethodTtl::Set(ttl) = plan.ttl {
		method.ttl = ttl;
	}
	if let Some(promote_guest) = plan.promote_guest {
		method.promote_guest = promote_guest;
	}
	check_promote_guest(provider, name, method.promote_guest)?;

	services.catalog.alter_authentication_method(txn, method)?;

	result_rows(&["method", "altered"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}
