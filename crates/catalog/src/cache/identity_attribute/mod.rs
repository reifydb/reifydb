// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::identity::{IdentityAttribute, IdentityAttributeId},
};

use crate::cache::{CatalogCache, MultiVersionIdentityAttribute};

impl CatalogCache {
	pub fn find_identity_attribute_at(
		&self,
		id: IdentityAttributeId,
		version: CommitVersion,
	) -> Option<IdentityAttribute> {
		self.identity_attributes.get(&id).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_identity_attribute_by_name_at(
		&self,
		name: &str,
		version: CommitVersion,
	) -> Option<IdentityAttribute> {
		self.identity_attributes_by_name.get(name).and_then(|entry| {
			let attribute_id = *entry.value();
			self.find_identity_attribute_at(attribute_id, version)
		})
	}

	pub fn list_all_identity_attributes_at(&self, version: CommitVersion) -> Vec<IdentityAttribute> {
		self.identity_attributes.iter().filter_map(|entry| entry.value().get(version)).collect()
	}

	pub fn set_identity_attribute(
		&self,
		id: IdentityAttributeId,
		version: CommitVersion,
		attribute: Option<IdentityAttribute>,
	) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.identity_attributes.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.identity_attributes_by_name.remove(&pre.name);
		}

		let multi = self.identity_attributes.get_or_insert_with(id, MultiVersionIdentityAttribute::new);
		if let Some(new) = attribute {
			self.identity_attributes_by_name.insert(new.name.clone(), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
mod tests;
