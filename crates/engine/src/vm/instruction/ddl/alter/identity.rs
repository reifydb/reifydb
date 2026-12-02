// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::security::AlterIdentityNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, params::Params, value::Value};

use crate::vm::{instruction::ddl::create::identity::resolve_attribute_assignments, services::Services};

pub(crate) fn alter_identity(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: AlterIdentityNode,
	params: &Params,
) -> Result<RecordBatch, ValueError> {
	let name = plan.name.text();

	let found = services.catalog.find_identity_by_name(&mut Transaction::Admin(&mut *txn), name)?;
	let Some(identity) = found else {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Identity,
			namespace: "system".to_string(),
			name: name.to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	let kind = identity.resolved_kind();
	if kind.is_builtin() {
		return Err(CatalogError::IdentityKindInvalid {
			name: name.to_string(),
			reason: format!("`{kind}` is a built-in identity and cannot be altered"),
			fragment: plan.name.clone(),
		}
		.into());
	}

	let resolved = resolve_attribute_assignments(services, txn, &plan.attributes, params)?;

	for (attribute, value) in resolved {
		services.catalog.set_identity_attribute_value(txn, identity.id, &attribute, value)?;
	}

	single_row([("identity", Value::Utf8(name.to_string())), ("altered", Value::Boolean(true))])
}
