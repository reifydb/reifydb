// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::object::{NamespaceId, ViewId},
		view::View,
	},
};

use crate::cache::{CatalogCache, MultiVersionView};

impl CatalogCache {
	pub fn find_view_at(&self, view: ViewId, version: CommitVersion) -> Option<View> {
		self.views.get(&view).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_view_by_name_at(&self, namespace: NamespaceId, name: &str, version: CommitVersion) -> Option<View> {
		self.views_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let view_id = *entry.value();
			self.find_view_at(view_id, version)
		})
	}

	pub fn find_view(&self, view: ViewId) -> Option<View> {
		self.views.get(&view).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_view_by_name(&self, namespace: NamespaceId, name: &str) -> Option<View> {
		self.views_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let view_id = *entry.value();
			self.find_view(view_id)
		})
	}

	pub fn set_view(&self, id: ViewId, version: CommitVersion, view: Option<View>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.views.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.views_by_name.remove(&(pre.namespace(), pre.name().to_string()));
		}

		let multi = self.views.get_or_insert_with(id, MultiVersionView::new);
		if let Some(new) = view {
			self.views_by_name.insert((new.namespace(), new.name().to_string()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
