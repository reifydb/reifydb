// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::CatalogError;
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::security::CreateIdentityAttributeNode;
use reifydb_rql_frontend::token::keyword::is_keyword;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_identity_attribute(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateIdentityAttributeNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	if matches!(name, "id" | "name" | "roles" | "kind") {
		return Err(CatalogError::IdentityAttributeNameInvalid {
			name: name.to_string(),
			reason: "reserved by $identity".to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	} else if is_keyword(name) {
		return Err(CatalogError::IdentityAttributeNameInvalid {
			name: name.to_string(),
			reason: "collides with an RQL keyword".to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	} else if name != name.to_lowercase() {
		return Err(CatalogError::IdentityAttributeNameInvalid {
			name: name.to_string(),
			reason: "must be lowercase".to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	} else if matches!(plan.value_type, ValueType::Any | ValueType::Option(_) | ValueType::Digest { .. }) {
		return Err(CatalogError::IdentityAttributeTypeUnsupported {
			name: name.to_string(),
			value_type: plan.value_type,
			fragment: plan.name.clone(),
		}
		.into());
	}

	services.catalog.create_identity_attribute(txn, name, plan.value_type)?;

	result_rows(&["attribute", "created"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}
