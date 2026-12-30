// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::connector::SinkId, sink::Sink},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_sink(rx: &mut Transaction<'_>, sink: SinkId) -> Result<Sink, ValueError> {
		CatalogStore::find_sink(rx, sink)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Sink with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				sink
			)))
		})
	}
}
