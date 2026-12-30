// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{index::PrimaryKeyId, object::ViewId},
	key::catalog::object::ViewKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::view::shape::view};

impl CatalogStore {
	pub(crate) fn get_view_pk_id(
		rx: &mut Transaction<'_>,
		view_id: ViewId,
	) -> Result<Option<PrimaryKeyId>, ValueError> {
		let multi = match rx.get(&[ViewKey::new(view_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return Ok(None),
		};

		let pk_id = view::get_primary_key(EncodedCatalogRow::view(&multi.bytes));

		if pk_id == 0 {
			Ok(None)
		} else {
			Ok(Some(PrimaryKeyId(pk_id)))
		}
	}
}

#[cfg(test)]
pub mod tests;
