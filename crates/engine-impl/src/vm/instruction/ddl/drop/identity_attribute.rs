// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::DropIdentityAttributeNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_identity_attribute(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropIdentityAttributeNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let attribute = services.catalog.find_identity_attribute_by_name(&mut Transaction::Admin(&mut *txn), name)?;

	match attribute {
		Some(attribute) => {
			services.catalog.drop_identity_attribute(txn, attribute.id)?;
			result_rows(
				&["attribute", "dropped"],
				vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]],
			)
		}
		None => {
			if plan.if_exists {
				result_rows(
					&["attribute", "dropped"],
					vec![vec![Value::Utf8(name.to_string()), Value::Bool(false)]],
				)
			} else {
				Err(CatalogError::NotFound {
					kind: CatalogObjectKind::IdentityAttribute,
					namespace: "system".to_string(),
					name: name.to_string(),
					fragment: plan.name.clone(),
				}
				.into())
			}
		}
	}
}
