// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::identity::GrantedRole, key::identity::GrantedRoleKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::granted_role::convert_granted_role};

impl CatalogStore {
	pub(crate) fn list_all_granted_roles(rx: &mut Transaction<'_>) -> Result<Vec<GrantedRole>, ValueError> {
		let mut result = Vec::new();
		let stream = rx.range(GrantedRoleKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			result.push(convert_granted_role(multi)?);
		}

		Ok(result)
	}
}

#[cfg(test)]
mod tests;
