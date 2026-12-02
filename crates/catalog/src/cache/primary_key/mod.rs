// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{id::index::PrimaryKeyId, key::PrimaryKey, object::ObjectId},
};

use crate::cache::{CatalogCache, MultiVersionPrimaryKey};

impl CatalogCache {
	pub fn find_primary_key_at(&self, primary_key_id: PrimaryKeyId, version: CommitVersion) -> Option<PrimaryKey> {
		self.primary_keys.get(&primary_key_id).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_primary_key(&self, primary_key_id: PrimaryKeyId) -> Option<PrimaryKey> {
		self.primary_keys.get(&primary_key_id).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn set_primary_key(&self, id: PrimaryKeyId, version: CommitVersion, primary_key: Option<PrimaryKey>) {
		let _guard = self.write_lock.lock();
		let multi = self.primary_keys.get_or_insert_with(id, MultiVersionPrimaryKey::new);
		if let Some(new) = primary_key {
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}

	pub fn set_primary_key_object(&self, object: ObjectId, primary_key_id: PrimaryKeyId) {
		let _guard = self.write_lock.lock();
		self.primary_keys_by_object.insert(object, primary_key_id);
	}

	pub fn find_primary_key_id_by_object(&self, object: ObjectId) -> Option<PrimaryKeyId> {
		self.primary_keys_by_object.get(&object).map(|entry| *entry.value())
	}
}

#[cfg(test)]
pub mod tests;
