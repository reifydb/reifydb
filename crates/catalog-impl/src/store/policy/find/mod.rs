// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::policy::{Policy, PolicyId},
	key::identity::PolicyKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::policy::{convert_policy, shape::policy},
};

impl CatalogStore {
	pub(crate) fn find_policy(rx: &mut Transaction<'_>, id: PolicyId) -> Result<Option<Policy>, ValueError> {
		rx.get(&[PolicyKey::new(id).into()])?.pop().flatten().map(convert_policy).transpose()
	}

	pub(crate) fn find_policy_by_name(rx: &mut Transaction<'_>, name: &str) -> Result<Option<Policy>, ValueError> {
		let stream = rx.range(PolicyKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			let policy_name = policy::get_name(EncodedCatalogRow::view(&multi.bytes));
			if !policy_name.is_empty() && name == policy_name {
				return Ok(Some(convert_policy(multi)?));
			}
		}

		Ok(None)
	}
}

#[cfg(test)]
mod tests;
