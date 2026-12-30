// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::Identity, key::identity::IdentityKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::identity::convert_identity};

impl CatalogStore {
	pub(crate) fn list_all_identities(rx: &mut Transaction<'_>) -> Result<Vec<Identity>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(IdentityKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_identity(multi)?);
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
