// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::policy::{Policy, PolicyId, PolicyOperation},
	key::identity::{PolicyKey, PolicyOpKey},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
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
