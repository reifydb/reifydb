// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::identity::{IdentityAttribute, IdentityAttributeId},
	key::identity::IdentityAttributeKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::identity_attribute::{convert_identity_attribute, shape::identity_attribute},
};

impl CatalogStore {
	pub(crate) fn find_identity_attribute(
		rx: &mut Transaction<'_>,
		id: IdentityAttributeId,
	) -> Result<Option<IdentityAttribute>, ValueError> {
		rx.get(&[IdentityAttributeKey::new(id).into()])?
			.pop()
			.flatten()
			.map(convert_identity_attribute)
			.transpose()
	}

	pub(crate) fn find_identity_attribute_by_name(
		rx: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<IdentityAttribute>, ValueError> {
		let stream = rx.range(IdentityAttributeKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			let attribute_name = identity_attribute::get_name(EncodedCatalogRow::view(&multi.bytes));
			if name == attribute_name {
				return Ok(Some(convert_identity_attribute(multi)?));
			}
		}

		Ok(None)
	}
}

#[cfg(test)]
mod tests;
