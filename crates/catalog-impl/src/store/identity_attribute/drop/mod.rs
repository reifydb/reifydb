// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::identity::IdentityAttributeId,
	key::{
		any::TaggedKey,
		identity::{IdentityAttributeKey, IdentityAttributeValueKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_identity_attribute(
		txn: &mut AdminTransaction,
		attribute: IdentityAttributeId,
	) -> Result<(), ValueError> {
		{
			let range = IdentityAttributeValueKey::full_scan();
			let mut stream = txn.range(range, RangeScope::All, 1024)?;
			let mut keys_to_remove = Vec::new();
			for entry in stream.by_ref() {
				let entry = entry?;
				if let TaggedKey::IdentityAttributeValue(key) = entry.key
					&& key.attribute == attribute
				{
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

		txn.remove(vec![(IdentityAttributeKey::new(attribute).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
