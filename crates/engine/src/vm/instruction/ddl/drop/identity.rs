// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::security::DropIdentityNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn drop_identity(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropIdentityNode,
) -> Result<RecordBatch, ValueError> {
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
			single_row([("identity", Value::Utf8(name.to_string())), ("dropped", Value::Boolean(true))])
		}
		None => {
			if plan.if_exists {
				single_row([
					("identity", Value::Utf8(name.to_string())),
					("dropped", Value::Boolean(false)),
				])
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
