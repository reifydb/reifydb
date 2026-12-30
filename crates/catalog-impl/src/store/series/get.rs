// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::buffer::SeriesId, series::Series},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_series(rx: &mut Transaction<'_>, series: SeriesId) -> Result<Series, ValueError> {
		Self::find_series(rx, series)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Series with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				series
			)))
		})
	}
}
