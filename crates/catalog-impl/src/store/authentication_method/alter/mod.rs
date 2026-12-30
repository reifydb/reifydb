// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::authentication_method::AuthenticationMethod, key::identity::AuthenticationMethodKey,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::authentication_method::encode_authentication_method};

impl CatalogStore {
	pub(crate) fn alter_authentication_method(
		txn: &mut AdminTransaction,
		method: &AuthenticationMethod,
	) -> Result<(), ValueError> {
		let row = encode_authentication_method(method)?;
		txn.set(vec![(AuthenticationMethodKey::new(method.id).into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
