// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{interface::catalog::identity::Identity, key::identity::IdentityKey};
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::identity::{IdentityId, IdentityKind},
};

use crate::{CatalogStore, store::identity::shape::identity};

impl CatalogStore {
	pub(crate) fn create_identity_with_id(
		txn: &mut AdminTransaction,
		name: &str,
		id: IdentityId,
		kind: IdentityKind,
	) -> Result<Identity, ValueError> {
		let mut row = identity::allocate();
		identity::set_identity(&mut row, id);
		identity::set_name(&mut row, name);
		identity::set_enabled(&mut row, true);
		identity::set_kind(&mut row, kind);

		txn.set(vec![(IdentityKey::new(id).into(), row.freeze().into())])?;

		Ok(Identity {
			id,
			name: name.to_string(),
			enabled: true,
			kind,
		})
	}

	pub(crate) fn create_identity(
		txn: &mut AdminTransaction,
		name: &str,
		kind: IdentityKind,
		clock: &Clock,
		rng: &Rng,
	) -> Result<Identity, ValueError> {
		if (Self::find_identity_by_name(&mut Transaction::Admin(&mut *txn), name)?).is_some() {
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Identity,
				namespace: "system".to_string(),
				name: name.to_string(),
				fragment: Fragment::None,
			}
			.into());
		}

		let id = IdentityId::generate(clock, rng);

		let mut row = identity::allocate();
		identity::set_identity(&mut row, id);
		identity::set_name(&mut row, name);
		identity::set_enabled(&mut row, true);
		identity::set_kind(&mut row, kind);

		txn.set(vec![(IdentityKey::new(id).into(), row.freeze().into())])?;

		Ok(Identity {
			id,
			name: name.to_string(),
			enabled: true,
			kind,
		})
	}
}

#[cfg(test)]
mod tests;
