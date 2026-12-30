// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::identity::{GrantedRole, RoleId},
	key::{
		any::TaggedKey,
		identity::{GrantedRoleKey, RoleKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_role(txn: &mut AdminTransaction, role: RoleId) -> Result<Vec<GrantedRole>, ValueError> {
		let mut grants = Vec::new();
		{
			let range = GrantedRoleKey::full_scan();
			let mut stream = txn.range(range, RangeScope::All, 1024)?;
			let mut keys_to_remove = Vec::new();
			for entry in stream.by_ref() {
				let entry = entry?;
				if let TaggedKey::GrantedRole(key) = entry.key
					&& key.role == role
				{
					keys_to_remove.push(key);
				}
			}
			drop(stream);
			for key in keys_to_remove {
				txn.remove(vec![(GrantedRoleKey::new(key.identity, key.role).into(), None)])?;
				grants.push(GrantedRole {
					identity: key.identity,
					role_id: key.role,
				});
			}
		}

		txn.remove(vec![(RoleKey::new(role).into(), None)])?;
		Ok(grants)
	}
}

#[cfg(test)]
mod tests;
