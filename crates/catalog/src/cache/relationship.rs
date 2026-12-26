// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::object::{NamespaceId, RelationshipId},
		relationship::{Relationship, RelationshipObject},
	},
};

use crate::cache::{CatalogCache, MultiVersionRelationship};

impl CatalogCache {
	pub fn find_relationship_at(&self, id: RelationshipId, version: CommitVersion) -> Option<Relationship> {
		self.relationships.get(&id).and_then(|entry| entry.value().get(version))
	}

	pub fn find_relationship_by_name_at(
		&self,
		namespace: NamespaceId,
		source: impl Into<RelationshipObject>,
		name: &str,
		version: CommitVersion,
	) -> Option<Relationship> {
		let key = (namespace, source.into(), name.to_string());
		self.relationships_by_name
			.get(&key)
			.and_then(|entry| self.find_relationship_at(*entry.value(), version))
	}

	pub fn set_relationship(&self, id: RelationshipId, version: CommitVersion, relationship: Option<Relationship>) {
		if let Some(entry) = self.relationships.get(&id)
			&& let Some(prior) = entry.value().get_latest()
		{
			let name_key = (prior.namespace, prior.source, prior.name.clone());
			self.relationships_by_name.remove(&name_key);
		}

		let multi = self.relationships.get_or_insert_with(id, MultiVersionRelationship::new);
		match relationship {
			Some(new) => {
				let name_key = (new.namespace, new.source, new.name.clone());

				multi.value().insert(version, new);

				self.relationships_by_name.insert(name_key, id);
			}
			None => {
				multi.value().remove(version);
			}
		}
	}
}
