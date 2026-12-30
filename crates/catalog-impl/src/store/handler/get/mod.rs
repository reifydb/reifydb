// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{handler::Handler, id::routine::HandlerId},
	return_internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_handler(rx: &mut Transaction<'_>, handler: HandlerId) -> Result<Handler, ValueError> {
		match Self::find_handler(rx, handler)? {
			Some(def) => Ok(def),
			None => return_internal_error!("Handler with ID {:?} not found in catalog.", handler),
		}
	}
}

#[cfg(test)]
pub mod tests;
