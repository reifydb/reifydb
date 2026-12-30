// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::security::AlterPolicyNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn alter_policy(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: AlterPolicyNode,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let policy = services
		.catalog
		.find_policy_by_name(&mut Transaction::Admin(&mut *txn), name)?
		.filter(|policy| policy.target_type.as_str() == plan.target_type)
		.ok_or_else(|| CatalogError::NotFound {
			kind: CatalogObjectKind::Policy,
			namespace: "system".to_string(),
			name: name.to_string(),
			fragment: Fragment::None,
		})?;

	services.catalog.alter_policy(txn, policy.id, plan.enable)?;

	result_rows(&["policy", "altered"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}
