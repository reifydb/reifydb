// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{dictionary::DictionaryId, value_type::ValueType},
};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct DictionaryToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub value_type: ValueType,
	pub id_type: ValueType,
}

impl DictionaryToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait DictionaryCatalog {
	fn find_dictionary(
		&self,
		txn: &mut Transaction<'_>,
		id: DictionaryId,
	) -> Result<Option<Dictionary>, ValueError>;

	fn find_dictionary_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Dictionary>, ValueError>;

	fn get_dictionary(&self, txn: &mut Transaction<'_>, id: DictionaryId) -> Result<Dictionary, ValueError>;

	fn create_dictionary(
		&self,
		txn: &mut AdminTransaction,
		to_create: DictionaryToCreate,
	) -> Result<Dictionary, ValueError>;

	fn drop_dictionary(&self, txn: &mut AdminTransaction, dictionary: Dictionary) -> Result<(), ValueError>;

	fn list_dictionaries(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Dictionary>, ValueError>;

	fn list_all_dictionaries(&self, txn: &mut Transaction<'_>) -> Result<Vec<Dictionary>, ValueError>;
}
