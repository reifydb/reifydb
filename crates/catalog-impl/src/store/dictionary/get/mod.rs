// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::dictionary::Dictionary, return_internal_error};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_dictionary(
		rx: &mut Transaction<'_>,
		dictionary: DictionaryId,
	) -> Result<Dictionary, ValueError> {
		match Self::find_dictionary(rx, dictionary)? {
			Some(dict) => Ok(dict),
			None => return_internal_error!(
				"Dictionary with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				dictionary
			),
		}
	}
}

#[cfg(test)]
pub mod tests;
