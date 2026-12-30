// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::DropIdentityNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_identity(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropIdentityNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let identity = services.catalog.find_identity_by_name(&mut Transaction::Admin(&mut *txn), name)?;

	match identity {
		Some(identity) => {
			let kind = identity.resolved_kind();
			if kind.is_builtin() {
				return Err(CatalogError::IdentityKindInvalid {
					name: name.to_string(),
					reason: format!("`{kind}` is a built-in identity and cannot be dropped"),
					fragment: plan.name.clone(),
				}
				.into());
			}
			if kind != plan.kind {
				return Err(CatalogError::IdentityKindInvalid {
					name: name.to_string(),
					reason: format!("`{name}` is a {kind}, not a {}", plan.kind),
					fragment: plan.name.clone(),
				}
				.into());
			}
			services.catalog.drop_identity(txn, identity.id)?;
			result_rows(
				&["identity", "dropped"],
				vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]],
			)
		}
		None => {
			if plan.if_exists {
				result_rows(
					&["identity", "dropped"],
					vec![vec![Value::Utf8(name.to_string()), Value::Bool(false)]],
				)
			} else {
				Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Identity,
					namespace: "system".to_string(),
					name: name.to_string(),
					fragment: plan.name.clone(),
				}
				.into())
			}
		}
	}
}
