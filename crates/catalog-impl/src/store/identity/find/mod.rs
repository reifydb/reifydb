// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{interface::catalog::identity::Identity, key::identity::IdentityKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	CatalogStore,
	store::identity::{convert_identity, shape::identity},
};

impl CatalogStore {
	#[allow(dead_code)]
	pub(crate) fn find_identity(rx: &mut Transaction<'_>, id: IdentityId) -> Result<Option<Identity>, ValueError> {
		rx.get(&[IdentityKey::new(id).into()])?.pop().flatten().map(convert_identity).transpose()
	}

	pub(crate) fn find_identity_by_name(
		rx: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Identity>, ValueError> {
		let stream = rx.range(IdentityKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			let identity_name = identity::get_name(EncodedCatalogRow::view(&multi.bytes));
			if name == identity_name {
				return Ok(Some(convert_identity(multi)?));
			}
		}

		Ok(None)
	}
}

#[cfg(test)]
mod tests;
