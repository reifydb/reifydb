// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::namespace::NamespaceToCreate;
use reifydb_core::interface::catalog::{change::CatalogTrackNamespaceChangeOperations, id::object::NamespaceId};
use reifydb_rql_compiler::nodes::create::CreateRemoteNamespaceNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_remote_namespace(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateRemoteNamespaceNode,
) -> Result<Variable, ValueError> {
	let full_name: String = plan.segments.iter().map(|s| s.text()).collect::<Vec<_>>().join("::");

	let mut parent_id = NamespaceId::ROOT;
	for i in 0..plan.segments.len().saturating_sub(1) {
		let prefix: String = plan.segments[..=i].iter().map(|s| s.text()).collect::<Vec<_>>().join("::");
		if let Some(existing) =
			services.catalog.find_namespace_by_name(&mut Transaction::Admin(txn), &prefix)?
		{
			parent_id = existing.id();
		} else {
			let result = services.catalog.create_namespace(
				txn,
				NamespaceToCreate {
					namespace_fragment: Some(plan.segments[i].clone()),
					name: prefix,
					local_name: plan.segments[i].text().to_string(),
					parent_id,
					grpc: None,
					token: None,
				},
			)?;
			txn.track_namespace_created(result.clone())?;
			parent_id = result.id();
		}
	}

	if services.catalog.find_namespace_by_name(&mut Transaction::Admin(txn), &full_name)?.is_some()
		&& plan.if_not_exists
	{
		return result_rows(&["namespace", "created"], vec![vec![Value::Utf8(full_name), Value::Bool(false)]]);
	}

	let grpc_text = plan.grpc.text().to_string();
	let token_text = plan.token.as_ref().map(|t| t.text().to_string());
	let result = services.catalog.create_namespace(
		txn,
		NamespaceToCreate {
			namespace_fragment: plan.segments.last().cloned(),
			name: full_name,
			local_name: plan.segments.last().unwrap().text().to_string(),
			parent_id,
			grpc: Some(grpc_text),
			token: token_text,
		},
	)?;
	txn.track_namespace_created(result.clone())?;

	result_rows(&["namespace", "created"], vec![vec![Value::Utf8(result.name().to_string()), Value::Bool(true)]])
}

#[cfg(test)]
pub mod tests;
