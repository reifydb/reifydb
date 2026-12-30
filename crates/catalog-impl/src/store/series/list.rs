// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::buffer::SeriesId, series::Series},
	key::{any::TaggedKey, series::SeriesKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn list_series(rx: &mut Transaction<'_>) -> Result<Vec<Series>, ValueError> {
		let mut result = Vec::new();

		let mut series_data: Vec<SeriesId> = Vec::new();
		{
			let stream = rx.range(SeriesKey::full_scan(), RangeScope::All, 1024)?;

			for entry in stream {
				let entry = entry?;
				if let TaggedKey::Series(series_key) = &entry.key {
					series_data.push(series_key.series);
				}
			}
		}

		for series_id in series_data {
			result.push(Self::get_series(rx, series_id)?);
		}

		Ok(result)
	}
}
