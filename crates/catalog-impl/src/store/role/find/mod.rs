// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::identity::{Role, RoleId},
	key::identity::RoleKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::role::{convert_role, shape::role},
};

impl CatalogStore {
	#[allow(dead_code)]
	pub(crate) fn find_role(rx: &mut Transaction<'_>, id: RoleId) -> Result<Option<Role>, ValueError> {
		rx.get(&[RoleKey::new(id).into()])?.pop().flatten().map(convert_role).transpose()
	}

	pub(crate) fn find_role_by_name(rx: &mut Transaction<'_>, name: &str) -> Result<Option<Role>, ValueError> {
		let stream = rx.range(RoleKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			let role_name = role::get_name(EncodedCatalogRow::view(&multi.bytes));
			if name == role_name {
				return Ok(Some(convert_role(multi)?));
			}
		}

		Ok(None)
	}
}

#[cfg(test)]
mod tests;
