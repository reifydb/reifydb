// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::object::WindowedViewGroupId, windowed_view_group::WindowedViewGroup},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_windowed_view_group(
		rx: &mut Transaction<'_>,
		group: WindowedViewGroupId,
	) -> Result<WindowedViewGroup, ValueError> {
		CatalogStore::find_windowed_view_group(rx, group)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"WindowedViewGroup with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				group
			)))
		})
	}
}
