// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::identity::AuthenticationMethodKey;
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::store::authentication_method::convert_authentication_method;

pub(crate) fn load_authentication_methods(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let stream = rx.range(AuthenticationMethodKey::full_scan(), RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let version = multi.version;
		let method = convert_authentication_method(multi)?;
		catalog.set_authentication_method(method.id, version, Some(method));
	}

	Ok(())
}
