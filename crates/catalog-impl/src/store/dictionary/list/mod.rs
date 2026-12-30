// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{reader::Reader, row::catalog::EncodedCatalogRow, typeinfo::decode_value_type};
use reifydb_model::{
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
	key::{catalog::dictionary::DictionaryKey, namespace::NamespaceDictionaryKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::{
	CatalogStore,
	store::dictionary::shape::{dictionary, dictionary_namespace},
};

impl CatalogStore {
	pub(crate) fn list_dictionaries(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<Dictionary>, ValueError> {
		let mut dictionary_ids = Vec::new();
		{
			let stream = rx.range(NamespaceDictionaryKey::full_scan(namespace), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				let bytes = EncodedCatalogRow::view(&multi.bytes);
				dictionary_ids.push(DictionaryId(dictionary_namespace::get_id(bytes)));
			}
		}

		let mut dictionaries = Vec::new();
		for dictionary_id in dictionary_ids {
			if let Some(dictionary) = Self::find_dictionary(rx, dictionary_id)? {
				dictionaries.push(dictionary);
			}
		}

		Ok(dictionaries)
	}

	pub(crate) fn list_all_dictionaries(rx: &mut Transaction<'_>) -> Result<Vec<Dictionary>, ValueError> {
		let mut dictionaries = Vec::new();

		let stream = rx.range(DictionaryKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let id = DictionaryId(dictionary::get_id(bytes));
			let namespace = NamespaceId(dictionary::get_namespace(bytes));
			let name = dictionary::get_name(bytes).to_string();
			let value_type =
				decode_value_type(&mut Reader::new(dictionary::get_value_type(bytes).as_bytes()))
					.unwrap_or_else(|error| {
						panic!("invalid persisted value type of dictionary {id:?}: {error}")
					});
			let id_type = decode_value_type(&mut Reader::new(dictionary::get_id_type(bytes).as_bytes()))
				.unwrap_or_else(|error| {
					panic!("invalid persisted id type of dictionary {id:?}: {error}")
				});

			dictionaries.push(Dictionary {
				id,
				namespace,
				name,
				value_type,
				id_type,
			});
		}

		Ok(dictionaries)
	}
}

#[cfg(test)]
pub mod tests;
