// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::security::DropRoleNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn drop_role(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropRoleNode,
) -> Result<RecordBatch, ValueError> {
	let name = plan.name.text();

	let role = services.catalog.find_role_by_name(&mut Transaction::Admin(&mut *txn), name)?;

	match role {
		Some(role) => {
			services.catalog.drop_role(txn, role.id)?;
			single_row([("role", Value::Utf8(name.to_string())), ("dropped", Value::Boolean(true))])
		}
		None => {
			if plan.if_exists {
				single_row([
					("role", Value::Utf8(name.to_string())),
					("dropped", Value::Boolean(false)),
				])
			} else {
				Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Role,
					namespace: "system".to_string(),
					name: name.to_string(),
					fragment: plan.name.clone(),
				}
				.into())
			}
		}
	}
}
