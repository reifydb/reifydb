// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::identity::GrantedRole,
	key::{
		any::TaggedKey,
		identity::{GrantedRoleKey, IdentityAttributeValueKey, IdentityKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_identity(
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<Vec<GrantedRole>, ValueError> {
		let mut grants = Vec::new();
		{
			let range = GrantedRoleKey::identity_scan(identity);
			let mut stream = txn.range(range, RangeScope::All, 1024)?;
			let mut keys_to_remove = Vec::new();
			for entry in stream.by_ref() {
				let entry = entry?;
				if let TaggedKey::GrantedRole(key) = entry.key {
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

		{
			let range = IdentityAttributeValueKey::identity_scan(identity);
			let mut stream = txn.range(range, RangeScope::All, 1024)?;
			let mut keys_to_remove = Vec::new();
			for entry in stream.by_ref() {
				let entry = entry?;
				if let TaggedKey::IdentityAttributeValue(key) = entry.key {
					keys_to_remove.push(key);
				}
			}
			drop(stream);
			for key in keys_to_remove {
				txn.remove(vec![(
					IdentityAttributeValueKey::new(key.identity, key.attribute).into(),
					None,
				)])?;
			}
		}

		Self::drop_tokens_by_identity(txn, identity)?;
		txn.remove(vec![(IdentityKey::new(identity).into(), None)])?;
		Ok(grants)
	}
}

#[cfg(test)]
mod tests;
