// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{id::object::NamespaceId, namespace::Namespace},
};

use crate::cache::{CatalogCache, MultiVersionNamespace};

impl CatalogCache {
	pub fn find_namespace_at(&self, namespace: NamespaceId, version: CommitVersion) -> Option<Namespace> {
		self.namespaces.get(&namespace).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_namespace_by_name_at(&self, namespace: &str, version: CommitVersion) -> Option<Namespace> {
		self.namespaces_by_name.get(namespace).and_then(|entry| {
			let namespace_id = *entry.value();
			self.find_namespace_at(namespace_id, version)
		})
	}

	pub fn find_namespace(&self, namespace: NamespaceId) -> Option<Namespace> {
		self.namespaces.get(&namespace).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_namespace_by_name(&self, namespace: &str) -> Option<Namespace> {
		self.namespaces_by_name.get(namespace).and_then(|entry| {
			let namespace_id = *entry.value();
			self.find_namespace(namespace_id)
		})
	}

	pub fn find_child_namespace_at(
		&self,
		parent_id: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Namespace> {
		self.namespaces.iter().find_map(|entry| {
			let ns = entry.value().get(version)?;
			if ns.local_name() == name && ns.parent_id() == parent_id {
				Some(ns)
			} else {
				None
			}
		})
	}

	pub fn find_child_namespace(&self, parent_id: NamespaceId, name: &str) -> Option<Namespace> {
		self.namespaces.iter().find_map(|entry| {
			let ns = entry.value().get_latest()?;
			if ns.local_name() == name && ns.parent_id() == parent_id {
				Some(ns)
			} else {
				None
			}
		})
	}

	pub fn set_namespace(&self, id: NamespaceId, version: CommitVersion, namespace: Option<Namespace>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.namespaces.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.namespaces_by_name.remove(pre.name());
		}

		let multi = self.namespaces.get_or_insert_with(id, MultiVersionNamespace::new);
		if let Some(new) = namespace {
			self.namespaces_by_name.insert(new.name().to_string(), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
mod tests;
