// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::{connector::SourceId, object::NamespaceId},
		source::Source,
	},
};

use crate::cache::{CatalogCache, MultiVersionSource};

impl CatalogCache {
	pub fn find_source_at(&self, source: SourceId, version: CommitVersion) -> Option<Source> {
		self.sources.get(&source).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_source_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Source> {
		self.sources_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let object_id = *entry.value();
			self.find_source_at(object_id, version)
		})
	}

	pub fn find_source(&self, source: SourceId) -> Option<Source> {
		self.sources.get(&source).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_source_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Source> {
		self.sources_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let object_id = *entry.value();
			self.find_source(object_id)
		})
	}

	pub fn set_source(&self, id: SourceId, version: CommitVersion, source: Option<Source>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.sources.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.sources_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.sources.get_or_insert_with(id, MultiVersionSource::new);
		if let Some(new) = source {
			self.sources_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
