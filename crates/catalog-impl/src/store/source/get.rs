// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::connector::SourceId, source::Source},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_source(rx: &mut Transaction<'_>, source: SourceId) -> Result<Source, ValueError> {
		CatalogStore::find_source(rx, source)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Source with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				source
			)))
		})
	}
}
