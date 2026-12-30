// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::authentication_method::{AuthenticationMethod, AuthenticationMethodToCreate},
	key::identity::AuthenticationMethodKey,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{authentication_method::encode_authentication_method, sequence::system::SystemSequence},
};

impl CatalogStore {
	pub(crate) fn create_authentication_method(
		txn: &mut AdminTransaction,
		to_create: AuthenticationMethodToCreate,
	) -> Result<AuthenticationMethod, ValueError> {
		if Self::find_authentication_method_by_name(&mut Transaction::Admin(&mut *txn), &to_create.name)?
			.is_some()
		{
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::AuthenticationMethod,
				namespace: "system".to_string(),
				name: to_create.name,
				fragment: Fragment::None,
			}
			.into());
		}

		let method = AuthenticationMethod {
			id: SystemSequence::next_authentication_method_id(txn)?,
			name: to_create.name,
			ttl: to_create.ttl,
			promote_guest: to_create.promote_guest,
			properties: to_create.properties,
		};

		let row = encode_authentication_method(&method)?;
		txn.set(vec![(AuthenticationMethodKey::new(method.id).into(), row.freeze().into())])?;

		Ok(method)
	}
}

#[cfg(test)]
mod tests;
