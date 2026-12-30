// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::view::View,
	key::{any::TaggedKey, catalog::object::ViewKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn list_views_all(rx: &mut Transaction<'_>) -> Result<Vec<View>, ValueError> {
		let mut result = Vec::new();

		let mut view_ids = Vec::new();
		{
			let stream = rx.range(ViewKey::full_scan(), RangeScope::All, 1024)?;
			for entry in stream {
				let entry = entry?;
				if let TaggedKey::View(view_key) = &entry.key {
					view_ids.push(view_key.view);
				}
			}
		}

		for view_id in view_ids {
			if let Some(view) = Self::find_view(rx, view_id)? {
				result.push(view);
			}
		}

		Ok(result)
	}
}
