// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::Identity, key::identity::IdentityKey};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::identity::shape::identity};

impl CatalogStore {
	pub(crate) fn update_identity(txn: &mut AdminTransaction, entity: &Identity) -> Result<(), ValueError> {
		let mut row = identity::allocate();
		identity::set_identity(&mut row, entity.id);
		identity::set_name(&mut row, &entity.name);
		identity::set_enabled(&mut row, entity.enabled);
		identity::set_kind(&mut row, entity.kind);

		txn.set(vec![(IdentityKey::new(entity.id).into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
