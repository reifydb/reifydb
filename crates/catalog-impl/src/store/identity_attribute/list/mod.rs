// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::IdentityAttribute, key::identity::IdentityAttributeKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::identity_attribute::convert_identity_attribute};

impl CatalogStore {
	pub(crate) fn list_all_identity_attributes(
		rx: &mut Transaction<'_>,
	) -> Result<Vec<IdentityAttribute>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(IdentityAttributeKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_identity_attribute(multi)?);
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
