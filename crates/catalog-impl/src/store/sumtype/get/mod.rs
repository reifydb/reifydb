// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::sumtype::SumType, return_internal_error};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_sumtype(rx: &mut Transaction<'_>, sumtype: SumTypeId) -> Result<SumType, ValueError> {
		match Self::find_sumtype(rx, sumtype)? {
			Some(def) => Ok(def),
			None => return_internal_error!("SumType with ID {:?} not found in catalog.", sumtype),
		}
	}
}

#[cfg(test)]
pub mod tests;
