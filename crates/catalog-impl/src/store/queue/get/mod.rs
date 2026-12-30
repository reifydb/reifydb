// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::buffer::QueueId, queue::Queue},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_queue(rx: &mut Transaction<'_>, queue: QueueId) -> Result<Queue, ValueError> {
		Self::find_queue(rx, queue)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Queue with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				queue
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
