// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::Role, key::identity::RoleKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::role::convert_role};

impl CatalogStore {
	pub(crate) fn list_all_roles(rx: &mut Transaction<'_>) -> Result<Vec<Role>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(RoleKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_role(multi)?);
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
