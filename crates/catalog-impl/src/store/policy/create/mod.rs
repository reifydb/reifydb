// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::policy::{Policy, PolicyOperation, PolicyToCreate},
	key::identity::{PolicyKey, PolicyOpKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{
		policy::shape::{policy, policy_op},
		sequence::system::SystemSequence,
	},
};

impl CatalogStore {
	pub(crate) fn create_policy(
		txn: &mut AdminTransaction,
		to_create: PolicyToCreate,
	) -> Result<(Policy, Vec<PolicyOperation>), ValueError> {
		if let Some(ref name) = to_create.name
			&& (Self::find_policy_by_name(&mut Transaction::Admin(&mut *txn), name)?).is_some()
		{
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Policy,
				namespace: "system".to_string(),
				name: name.clone(),
				fragment: Fragment::None,
			}
			.into());
		}

		for op in &to_create.operations {
			if !to_create.target_type.is_valid_operation(&op.operation) {
				return Err(CatalogError::PolicyInvalidOperation {
					target_type: to_create.target_type.as_str(),
					operation: op.operation.clone(),
					valid: to_create.target_type.valid_operation_names(),
					policy_name: to_create.name.clone(),
				}
				.into());
			}
		}

		let policy_id = SystemSequence::next_policy_id(txn)?;

		let mut row = policy::allocate();
		policy::set_id(&mut row, policy_id);
		policy::set_name(&mut row, to_create.name.as_deref().unwrap_or(""));
		policy::set_target_type(&mut row, to_create.target_type.as_str());
		policy::set_target_namespace(&mut row, to_create.target_namespace.as_deref().unwrap_or(""));
		policy::set_target_object(&mut row, to_create.target_object.as_deref().unwrap_or(""));
		policy::set_enabled(&mut row, true);

		txn.set(vec![(PolicyKey::new(policy_id).into(), row.freeze().into())])?;

		let mut ops = Vec::new();
		for (i, op) in to_create.operations.iter().enumerate() {
			let mut op_row = policy_op::allocate();
			policy_op::set_policy_id(&mut op_row, policy_id);
			policy_op::set_operation(&mut op_row, &op.operation);
			policy_op::set_body_source(&mut op_row, &op.body_source);

			txn.set(vec![(PolicyOpKey::new(policy_id, i as u64).into(), op_row.freeze().into())])?;

			ops.push(PolicyOperation {
				policy_id,
				operation: op.operation.clone(),
				body_source: op.body_source.clone(),
			});
		}

		let def = Policy {
			id: policy_id,
			name: to_create.name,
			target_type: to_create.target_type,
			target_namespace: to_create.target_namespace,
			target_object: to_create.target_object,
			enabled: true,
		};

		Ok((def, ops))
	}
}

#[cfg(test)]
mod tests;
