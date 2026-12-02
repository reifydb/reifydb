// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{dictionary::Dictionary, id::object::NamespaceId},
};
use reifydb_value::value::dictionary::DictionaryId;

use crate::cache::{CatalogCache, MultiVersionDictionary};

impl CatalogCache {
	pub fn find_dictionary_at(&self, dictionary: DictionaryId, version: CommitVersion) -> Option<Dictionary> {
		self.dictionaries.get(&dictionary).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_dictionary_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Dictionary> {
		self.dictionaries_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let dictionary_id = *entry.value();
			self.find_dictionary_at(dictionary_id, version)
		})
	}

	pub fn find_dictionary(&self, dictionary: DictionaryId) -> Option<Dictionary> {
		self.dictionaries.get(&dictionary).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_dictionary_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Dictionary> {
		self.dictionaries_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let dictionary_id = *entry.value();
			self.find_dictionary(dictionary_id)
		})
	}

	pub fn set_dictionary(&self, id: DictionaryId, version: CommitVersion, dictionary: Option<Dictionary>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.dictionaries.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.dictionaries_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.dictionaries.get_or_insert_with(id, MultiVersionDictionary::new);
		if let Some(new) = dictionary {
			self.dictionaries_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
