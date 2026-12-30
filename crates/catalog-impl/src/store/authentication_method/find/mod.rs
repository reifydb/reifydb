// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::authentication_method::{AuthenticationMethod, AuthenticationMethodId},
	key::identity::AuthenticationMethodKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::authentication_method::{convert_authentication_method, shape::authentication_method},
};

impl CatalogStore {
	pub(crate) fn find_authentication_method(
		rx: &mut Transaction<'_>,
		id: AuthenticationMethodId,
	) -> Result<Option<AuthenticationMethod>, ValueError> {
		rx.get(&[AuthenticationMethodKey::new(id).into()])?
			.pop()
			.flatten()
			.map(convert_authentication_method)
			.transpose()
	}

	pub(crate) fn find_authentication_method_by_name(
		rx: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<AuthenticationMethod>, ValueError> {
		let stream = rx.range(AuthenticationMethodKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			if authentication_method::get_name(EncodedCatalogRow::view(&multi.bytes)) == name {
				return Ok(Some(convert_authentication_method(multi)?));
			}
		}

		Ok(None)
	}
}

#[cfg(test)]
mod tests;
