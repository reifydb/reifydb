// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::routine::{MigrationEventId, MigrationId},
		migration::{Migration, MigrationEvent},
	},
};

use crate::cache::{CatalogCache, MultiVersionMigration, MultiVersionMigrationEvent};

impl CatalogCache {
	pub fn find_migration_by_name(&self, name: &str) -> Option<Migration> {
		self.migrations_by_name.get(&name.to_string()).and_then(|entry| {
			let migration_id = *entry.value();
			self.migrations.get(&migration_id).and_then(|m| m.value().get_latest())
		})
	}

	pub fn set_migration(&self, id: MigrationId, version: CommitVersion, migration: Option<Migration>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.migrations.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.migrations_by_name.remove(&pre.name);
		}

		let multi = self.migrations.get_or_insert_with(id, MultiVersionMigration::new);
		if let Some(new) = migration {
			self.migrations_by_name.insert(new.name.clone(), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}

	pub fn set_migration_event(&self, id: MigrationEventId, version: CommitVersion, event: Option<MigrationEvent>) {
		let _guard = self.write_lock.lock();
		let multi = self.migration_events.get_or_insert_with(id, MultiVersionMigrationEvent::new);
		if let Some(new) = event {
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}
