// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{interface::catalog::identity::Role, key::identity::RoleKey};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{role::shape::role, sequence::system::SystemSequence},
};

impl CatalogStore {
	pub(crate) fn create_role(txn: &mut AdminTransaction, name: &str) -> Result<Role, ValueError> {
		if (Self::find_role_by_name(&mut Transaction::Admin(&mut *txn), name)?).is_some() {
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Role,
				namespace: "system".to_string(),
				name: name.to_string(),
				fragment: Fragment::None,
			}
			.into());
		}

		let role_id = SystemSequence::next_role_id(txn)?;

		let mut row = role::allocate();
		role::set_id(&mut row, role_id);
		role::set_name(&mut row, name);

		txn.set(vec![(RoleKey::new(role_id).into(), row.freeze().into())])?;

		Ok(Role {
			id: role_id,
			name: name.to_string(),
		})
	}
}

#[cfg(test)]
mod tests;
