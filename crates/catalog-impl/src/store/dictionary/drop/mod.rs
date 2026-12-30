// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::{catalog::dictionary::DictionaryKey, namespace::NamespaceDictionaryKey};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_dictionary(txn: &mut AdminTransaction, dictionary: DictionaryId) -> Result<(), ValueError> {
		if let Some(dictionary_def) = Self::find_dictionary(&mut Transaction::Admin(&mut *txn), dictionary)? {
			txn.remove(vec![(
				NamespaceDictionaryKey::new(dictionary_def.namespace, dictionary).into(),
				None,
			)])?;
		}

		txn.remove(vec![(DictionaryKey::new(dictionary).into(), None)])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
