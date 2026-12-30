// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::IdentityAttributeId, key::identity::IdentityAttributeValueKey};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn remove_identity_attribute_value(
		txn: &mut AdminTransaction,
		identity: IdentityId,
		attribute: IdentityAttributeId,
	) -> Result<(), ValueError> {
		txn.remove(vec![(IdentityAttributeValueKey::new(identity, attribute).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
