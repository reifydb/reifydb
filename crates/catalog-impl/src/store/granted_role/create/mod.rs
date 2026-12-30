// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::identity::{GrantedRole, RoleId},
	key::identity::GrantedRoleKey,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{CatalogStore, store::granted_role::shape::granted_role};

impl CatalogStore {
	pub(crate) fn grant_role(
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role: RoleId,
	) -> Result<GrantedRole, ValueError> {
		let mut row = granted_role::allocate();
		granted_role::set_identity(&mut row, identity);
		granted_role::set_role_id(&mut row, role);

		txn.set(vec![(GrantedRoleKey::new(identity, role).into(), row.freeze().into())])?;

		Ok(GrantedRole {
			identity,
			role_id: role,
		})
	}
}

#[cfg(test)]
mod tests;
