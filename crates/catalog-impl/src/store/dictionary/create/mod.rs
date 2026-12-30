// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::{typeinfo::encode_value_type, writer::Writer};
use reifydb_model::{
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
	key::{catalog::dictionary::DictionaryKey, namespace::NamespaceDictionaryKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{blob::Blob, dictionary::DictionaryId, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::{
		dictionary::shape::{dictionary, dictionary_namespace},
		sequence::system::SystemSequence,
	},
};

#[derive(Debug, Clone)]
pub struct DictionaryToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub value_type: ValueType,
	pub id_type: ValueType,
}

impl CatalogStore {
	pub(crate) fn create_dictionary(
		txn: &mut AdminTransaction,
		to_create: DictionaryToCreate,
	) -> Result<Dictionary, ValueError> {
		let namespace_id = to_create.namespace;

		if let Some(dictionary) = CatalogStore::find_dictionary_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			to_create.name.text(),
		)? {
			let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Dictionary,
				namespace: namespace.name().to_string(),
				name: dictionary.name,
				fragment: to_create.name.clone(),
			}
			.into());
		}

		let dictionary_id = SystemSequence::next_dictionary_id(txn)?;

		Self::store_dictionary(txn, dictionary_id, namespace_id, &to_create)?;

		Self::link_dictionary_to_namespace(txn, namespace_id, dictionary_id, to_create.name.text())?;

		Ok(Dictionary {
			id: dictionary_id,
			namespace: namespace_id,
			name: to_create.name.text().to_string(),
			value_type: to_create.value_type,
			id_type: to_create.id_type,
		})
	}

	fn store_dictionary(
		txn: &mut AdminTransaction,
		dictionary: DictionaryId,
		namespace: NamespaceId,
		to_create: &DictionaryToCreate,
	) -> Result<(), ValueError> {
		let mut row = dictionary::allocate();
		dictionary::set_id(&mut row, u64::from(dictionary));
		dictionary::set_namespace(&mut row, u64::from(namespace));
		dictionary::set_name(&mut row, to_create.name.text());
		dictionary::set_value_type(&mut row, &type_blob(&to_create.value_type));
		dictionary::set_id_type(&mut row, &type_blob(&to_create.id_type));

		txn.set(vec![(DictionaryKey::new(dictionary).into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_dictionary_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		dictionary: DictionaryId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = dictionary_namespace::allocate();
		dictionary_namespace::set_id(&mut row, u64::from(dictionary));
		dictionary_namespace::set_name(&mut row, name);

		txn.set(vec![(NamespaceDictionaryKey::new(namespace, dictionary).into(), row.freeze().into())])?;

		Ok(())
	}
}

fn type_blob(ty: &ValueType) -> Blob {
	let mut bytes = Vec::new();
	encode_value_type(&mut Writer::new(&mut bytes), ty)
		.unwrap_or_else(|error| panic!("dictionary type {ty} cannot be encoded: {error}"));
	Blob::from(bytes)
}

#[cfg(test)]
pub mod tests;
