// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::policy::PolicyId,
	key::{
		any::TaggedKey,
		identity::{PolicyKey, PolicyOpKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_policy(txn: &mut AdminTransaction, policy: PolicyId) -> Result<(), ValueError> {
		{
			let range = PolicyOpKey::policy_scan(policy);
			let mut stream = txn.range(range, RangeScope::All, 1024)?;
			let mut keys_to_remove = Vec::new();
			for entry in stream.by_ref() {
				let entry = entry?;
				if let TaggedKey::PolicyOp(key) = entry.key {
					keys_to_remove.push(key);
				}
			}
			drop(stream);
			for key in keys_to_remove {
				txn.remove(vec![(PolicyOpKey::new(key.policy, key.op_index).into(), None)])?;
			}
		}

		txn.remove(vec![(PolicyKey::new(policy).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
