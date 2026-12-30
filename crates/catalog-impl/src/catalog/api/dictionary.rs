// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::dictionary::{DictionaryCatalog, DictionaryToCreate};
use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::catalog::CatalogImpl;

impl DictionaryCatalog for CatalogImpl {
	fn find_dictionary(
		&self,
		txn: &mut Transaction<'_>,
		id: DictionaryId,
	) -> Result<Option<Dictionary>, ValueError> {
		CatalogImpl::find_dictionary(self, txn, id)
	}

	fn find_dictionary_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Dictionary>, ValueError> {
		CatalogImpl::find_dictionary_by_name(self, txn, namespace, name)
	}

	fn get_dictionary(&self, txn: &mut Transaction<'_>, id: DictionaryId) -> Result<Dictionary, ValueError> {
		CatalogImpl::get_dictionary(self, txn, id)
	}

	fn create_dictionary(
		&self,
		txn: &mut AdminTransaction,
		to_create: DictionaryToCreate,
	) -> Result<Dictionary, ValueError> {
		CatalogImpl::create_dictionary(self, txn, to_create)
	}

	fn drop_dictionary(&self, txn: &mut AdminTransaction, dictionary: Dictionary) -> Result<(), ValueError> {
		CatalogImpl::drop_dictionary(self, txn, dictionary)
	}

	fn list_dictionaries(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Dictionary>, ValueError> {
		CatalogImpl::list_dictionaries(self, txn, namespace)
	}

	fn list_all_dictionaries(&self, txn: &mut Transaction<'_>) -> Result<Vec<Dictionary>, ValueError> {
		CatalogImpl::list_all_dictionaries(self, txn)
	}
}
