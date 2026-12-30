// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::routine::ProcedureId,
	key::{
		any::TaggedKey,
		namespace::NamespaceProcedureKey,
		procedure::{ProcedureKey, ProcedureParamKey},
	},
};
use reifydb_transaction_api::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_procedure(txn: &mut AdminTransaction, procedure: ProcedureId) -> Result<(), ValueError> {
		if let Some(p) = Self::find_procedure(&mut Transaction::Admin(&mut *txn), procedure)? {
			txn.remove(vec![(NamespaceProcedureKey::new(p.namespace(), procedure).into(), None)])?;
		}

		let mut param_keys: Vec<ProcedureParamKey> = Vec::new();
		{
			let stream = txn.range(ProcedureParamKey::full_scan(procedure), RangeScope::All, 1024)?;
			for entry in stream {
				let entry = entry?;
				if let TaggedKey::ProcedureParam(k) = entry.key {
					param_keys.push(k);
				}
			}
		}
		for key in param_keys {
			txn.remove(vec![(key.clone().into(), None)])?;
		}

		txn.remove(vec![(ProcedureKey::new(procedure).into(), None)])?;

		Ok(())
	}
}
