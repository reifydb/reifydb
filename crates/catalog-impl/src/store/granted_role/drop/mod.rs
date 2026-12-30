// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::RoleId, key::identity::GrantedRoleKey};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn revoke_role(
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role: RoleId,
	) -> Result<(), ValueError> {
		txn.remove(vec![(GrantedRoleKey::new(identity, role).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
