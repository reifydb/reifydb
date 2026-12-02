// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{reader::Reader, row::catalog::EncodedCatalogRow, typeinfo::decode_value_type};
use reifydb_core::{
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
	key::{catalog::dictionary::DictionaryKey, namespace::NamespaceDictionaryKey},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::{
	CatalogStore,
	store::dictionary::shape::{dictionary, dictionary_namespace},
};

impl CatalogStore {
	pub(crate) fn find_dictionary(
		rx: &mut Transaction<'_>,
		dictionary_id: DictionaryId,
	) -> Result<Option<Dictionary>, ValueError> {
		let Some(multi) = rx.get(&[DictionaryKey::new(dictionary_id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
		let id = DictionaryId(dictionary::get_id(&bytes));
		let namespace = NamespaceId(dictionary::get_namespace(&bytes));
		let name = dictionary::get_name(&bytes).to_string();
		let value_type = decode_value_type(&mut Reader::new(dictionary::get_value_type(&bytes).as_bytes()))
			.unwrap_or_else(|error| panic!("invalid persisted value type of dictionary {id:?}: {error}"));
		let id_type = decode_value_type(&mut Reader::new(dictionary::get_id_type(&bytes).as_bytes()))
			.unwrap_or_else(|error| panic!("invalid persisted id type of dictionary {id:?}: {error}"));

		Ok(Some(Dictionary {
			id,
			namespace,
			name,
			value_type,
			id_type,
		}))
	}

	pub(crate) fn find_dictionary_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Dictionary>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceDictionaryKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_dictionary_id = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let dictionary_name = dictionary_namespace::get_name(bytes);
			if name == dictionary_name {
				found_dictionary_id = Some(DictionaryId(dictionary_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(dictionary_id) = found_dictionary_id else {
			return Ok(None);
		};

		Ok(Some(Self::get_dictionary(rx, dictionary_id)?))
	}
}

#[cfg(test)]
pub mod tests;
