// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::object::ViewId, view::View},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_view(rx: &mut Transaction<'_>, view: ViewId) -> Result<View, ValueError> {
		CatalogStore::find_view(rx, view)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"View with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				view
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
