// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::authentication_method::AuthenticationMethodId, key::identity::AuthenticationMethodKey,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_authentication_method(
		txn: &mut AdminTransaction,
		method: AuthenticationMethodId,
	) -> Result<(), ValueError> {
		txn.remove(vec![(AuthenticationMethodKey::new(method).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
