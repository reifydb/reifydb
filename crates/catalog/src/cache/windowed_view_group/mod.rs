// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::object::{NamespaceId, WindowedViewGroupId},
		windowed_view_group::WindowedViewGroup,
	},
};

use crate::cache::{CatalogCache, MultiVersionWindowedViewGroup};

impl CatalogCache {
	pub fn find_windowed_view_group_at(
		&self,
		group: WindowedViewGroupId,
		version: CommitVersion,
	) -> Option<WindowedViewGroup> {
		self.windowed_view_groups.get(&group).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_windowed_view_group_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<WindowedViewGroup> {
		self.windowed_view_groups_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let group_id = *entry.value();
			self.find_windowed_view_group_at(group_id, version)
		})
	}

	pub fn find_windowed_view_group(&self, group: WindowedViewGroupId) -> Option<WindowedViewGroup> {
		self.windowed_view_groups.get(&group).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_windowed_view_group_by_name(
		&self,
		namespace: NamespaceId,
		name: &str,
	) -> Option<WindowedViewGroup> {
		self.windowed_view_groups_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let group_id = *entry.value();
			self.find_windowed_view_group(group_id)
		})
	}

	pub fn set_windowed_view_group(
		&self,
		id: WindowedViewGroupId,
		version: CommitVersion,
		group: Option<WindowedViewGroup>,
	) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.windowed_view_groups.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.windowed_view_groups_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.windowed_view_groups.get_or_insert_with(id, MultiVersionWindowedViewGroup::new);
		if let Some(new) = group {
			self.windowed_view_groups_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
