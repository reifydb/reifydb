// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::id::{index::PrimaryKeyId, object::ViewId},
	key::catalog::object::ViewKey,
	return_internal_error,
};
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::view::shape::view};

impl CatalogStore {
	pub(crate) fn set_view_primary_key(
		txn: &mut AdminTransaction,
		view_id: ViewId,
		primary_key_id: PrimaryKeyId,
	) -> Result<(), ValueError> {
		let multi = match txn.get(&[ViewKey::new(view_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return_internal_error!(format!(
				"View with ID {} not found when setting primary key. This indicates a critical catalog inconsistency.",
				view_id.0
			)),
		};

		let mut updated_row = EncodedCatalogRow::try_from(multi.bytes.clone())?.thaw();
		view::set_primary_key(&mut updated_row, primary_key_id.0);

		txn.set(vec![(ViewKey::new(view_id).into(), updated_row.freeze().into())])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
