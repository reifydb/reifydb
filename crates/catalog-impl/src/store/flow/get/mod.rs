// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::flow::{Flow, FlowId},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub fn get_flow(rx: &mut Transaction<'_>, flow: FlowId) -> Result<Flow, ValueError> {
		CatalogStore::find_flow(rx, flow)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Flow with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				flow
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
