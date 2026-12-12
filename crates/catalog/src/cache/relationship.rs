// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::object::{NamespaceId, RelationshipId, TableId},
		relationship::Relationship,
	},
	util::multi::MultiVersionContainer,
};

use crate::cache::{CatalogCache, MultiVersionRelationship};

impl CatalogCache {
	pub fn find_relationship_at(&self, id: RelationshipId, version: CommitVersion) -> Option<Relationship> {
		self.relationships.get(&id).and_then(|entry| entry.value().get(version))
	}

	pub fn find_relationship(&self, id: RelationshipId) -> Option<Relationship> {
		self.relationships.get(&id).and_then(|entry| entry.value().get_latest())
	}

	pub fn find_relationship_by_name_at(
		&self,
		namespace: NamespaceId,
		source_table: TableId,
		name: &str,
		version: CommitVersion,
	) -> Option<Relationship> {
		let key = (namespace, source_table, name.to_string());
		self.relationships_by_name
			.get(&key)
			.and_then(|entry| self.find_relationship_at(*entry.value(), version))
	}

	pub fn find_relationship_by_name(
		&self,
		namespace: NamespaceId,
		source_table: TableId,
		name: &str,
	) -> Option<Relationship> {
		let key = (namespace, source_table, name.to_string());
		self.relationships_by_name.get(&key).and_then(|entry| self.find_relationship(*entry.value()))
	}

	pub fn list_relationships_from_at(&self, source_table: TableId, version: CommitVersion) -> Vec<Relationship> {
		match self.relationships_by_source.get(&source_table) {
			Some(entry) => {
				let ids = entry.value().get(version).unwrap_or_default();
				ids.into_iter().filter_map(|id| self.find_relationship_at(id, version)).collect()
			}
			None => Vec::new(),
		}
	}

	pub fn list_relationships_from(&self, source_table: TableId) -> Vec<Relationship> {
		match self.relationships_by_source.get(&source_table) {
			Some(entry) => {
				let ids = entry.value().get_latest().unwrap_or_default();
				ids.into_iter().filter_map(|id| self.find_relationship(id)).collect()
			}
			None => Vec::new(),
		}
	}

	pub fn set_relationship(&self, id: RelationshipId, version: CommitVersion, relationship: Option<Relationship>) {
		if let Some(entry) = self.relationships.get(&id)
			&& let Some(prior) = entry.value().get_latest()
		{
			let name_key = (prior.namespace, prior.source_table, prior.name.clone());
			self.relationships_by_name.remove(&name_key);

			if let Some(src_entry) = self.relationships_by_source.get(&prior.source_table) {
				let mut ids = src_entry.value().get_latest().unwrap_or_default();
				ids.retain(|existing| *existing != id);
				src_entry.value().insert(version, ids);
			}
		}

		let multi = self.relationships.get_or_insert_with(id, MultiVersionRelationship::new);
		match relationship {
			Some(new) => {
				let name_key = (new.namespace, new.source_table, new.name.clone());
				let source_table = new.source_table;

				multi.value().insert(version, new);

				self.relationships_by_name.insert(name_key, id);

				let src_entry = self
					.relationships_by_source
					.get_or_insert_with(source_table, MultiVersionContainer::new);
				let mut ids = src_entry.value().get_latest().unwrap_or_default();
				if !ids.contains(&id) {
					ids.push(id);
				}
				src_entry.value().insert(version, ids);
			}
			None => {
				multi.value().remove(version);
			}
		}
	}
}
