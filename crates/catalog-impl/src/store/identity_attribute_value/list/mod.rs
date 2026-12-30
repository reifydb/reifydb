// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::IdentityAttributeValue, key::identity::IdentityAttributeValueKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::identity_attribute_value::convert_identity_attribute_value};

impl CatalogStore {
	pub(crate) fn list_all_identity_attribute_values(
		rx: &mut Transaction<'_>,
	) -> Result<Vec<IdentityAttributeValue>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(IdentityAttributeValueKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_identity_attribute_value(multi)?);
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
