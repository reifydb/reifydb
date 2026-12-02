// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{id::object::NamespaceId, sumtype::SumType},
};
use reifydb_value::value::sumtype::SumTypeId;

use crate::cache::{CatalogCache, MultiVersionSumType};

impl CatalogCache {
	pub fn find_sumtype_at(&self, id: SumTypeId, version: CommitVersion) -> Option<SumType> {
		self.sumtypes.get(&id).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_sumtype_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<SumType> {
		self.sumtypes_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let id = *entry.value();
			self.find_sumtype_at(id, version)
		})
	}

	pub fn find_sumtype(&self, id: SumTypeId) -> Option<SumType> {
		self.sumtypes.get(&id).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_sumtype_by_name(&self, namespace: NamespaceId, name: &str) -> Option<SumType> {
		self.sumtypes_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let id = *entry.value();
			self.find_sumtype(id)
		})
	}

	pub fn set_sumtype(&self, id: SumTypeId, version: CommitVersion, def: Option<SumType>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.sumtypes.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.sumtypes_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.sumtypes.get_or_insert_with(id, MultiVersionSumType::new);
		if let Some(new) = def {
			self.sumtypes_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
