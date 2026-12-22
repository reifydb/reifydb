// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::{CatalogTrackMigrationChangeOperations, CatalogTrackMigrationEventChangeOperations},
	migration::{Migration, MigrationEvent},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalMigrationChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackMigrationChangeOperations for AdminTransaction {
	fn track_migration_created(&mut self, migration: Migration) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(migration),
			op: OperationType::Create,
		};
		self.changes.add_migration_change(change);
		Ok(())
	}
}

impl CatalogTrackMigrationEventChangeOperations for AdminTransaction {
	fn track_migration_event_created(&mut self, event: MigrationEvent) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(event),
			op: OperationType::Create,
		};
		self.changes.add_migration_event_change(change);
		Ok(())
	}
}

impl TransactionalMigrationChanges for AdminTransaction {
	fn find_migration_by_name(&self, name: &str) -> Option<&Migration> {
		self.changes.migration.find_latest(|migration| migration.name.as_str(), name)
	}
}
