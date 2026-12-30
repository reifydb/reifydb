// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::{catalog::object::SumTypeKey, namespace::NamespaceSumTypeKey};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_sumtype(txn: &mut AdminTransaction, sumtype: SumTypeId) -> Result<(), ValueError> {
		if let Some(sumtype_def) = Self::find_sumtype(&mut Transaction::Admin(&mut *txn), sumtype)? {
			txn.remove(vec![(NamespaceSumTypeKey::new(sumtype_def.namespace, sumtype).into(), None)])?;
		}

		txn.remove(vec![(SumTypeKey::new(sumtype).into(), None)])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
