// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::policy::{Policy, PolicyId, PolicyOperation, PolicyTargetType},
	key::identity::{PolicyKey, PolicyOpKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::policy::{convert_policy, convert_policy_op},
};

impl CatalogStore {
	pub(crate) fn list_all_policies(rx: &mut Transaction<'_>) -> Result<Vec<Policy>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(PolicyKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_policy(multi)?);
		}

		Ok(result)
	}

	pub(crate) fn list_durable_subscription_policy_ids(
		rx: &mut Transaction<'_>,
		namespace: &str,
		name: &str,
	) -> Result<Vec<PolicyId>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(PolicyKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let policy = convert_policy(entry?)?;
			if policy.target_type == PolicyTargetType::DurableSubscription
				&& policy.target_namespace.as_deref() == Some(namespace)
				&& policy.target_object.as_deref() == Some(name)
			{
				result.push(policy.id);
			}
		}

		Ok(result)
	}

	#[allow(dead_code)]
	pub(crate) fn list_policy_operations(
		rx: &mut Transaction<'_>,
		policy: PolicyId,
	) -> Result<Vec<PolicyOperation>, ValueError> {
		let mut result = Vec::new();
		let range = PolicyOpKey::policy_scan(policy);
		let stream = rx.range(range, RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_policy_op(multi)?);
		}

		Ok(result)
	}

	pub(crate) fn list_all_policy_operations(rx: &mut Transaction<'_>) -> Result<Vec<PolicyOperation>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(PolicyOpKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_policy_op(multi)?);
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
