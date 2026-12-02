// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::object::{NamespaceId, TableId},
		table::Table,
	},
};

use crate::cache::{CatalogCache, MultiVersionTable};

impl CatalogCache {
	pub fn find_table_at(&self, table: TableId, version: CommitVersion) -> Option<Table> {
		self.tables.get(&table).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_table_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<Table> {
		self.tables_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let table_id = *entry.value();
			self.find_table_at(table_id, version)
		})
	}

	pub fn find_table(&self, table: TableId) -> Option<Table> {
		self.tables.get(&table).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_table_by_name(&self, namespace: NamespaceId, name: &str) -> Option<Table> {
		self.tables_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let table_id = *entry.value();
			self.find_table(table_id)
		})
	}

	pub fn list_tables(&self) -> Vec<Table> {
		self.tables.iter().filter_map(|entry| entry.value().get_latest()).collect()
	}

	pub fn set_table(&self, id: TableId, version: CommitVersion, table: Option<Table>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.tables.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.tables_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.tables.get_or_insert_with(id, MultiVersionTable::new);
		if let Some(new) = table {
			self.tables_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
