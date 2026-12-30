// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::migration::{Migration, MigrationEvent},
	key::system::{MigrationEventKey, MigrationKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::{migration_event_from_row, migration_from_row};
use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn list_migrations(txn: &mut Transaction<'_>) -> Result<Vec<Migration>, ValueError> {
		let range = MigrationKey::full_scan();
		let mut results = Vec::new();
		for entry in txn.range(range, RangeScope::All, 1024)? {
			let entry = entry?;
			results.push(migration_from_row(EncodedCatalogRow::view(&entry.bytes)));
		}
		Ok(results)
	}

	pub(crate) fn list_migration_events(txn: &mut Transaction<'_>) -> Result<Vec<MigrationEvent>, ValueError> {
		let range = MigrationEventKey::full_scan();
		let mut results = Vec::new();
		for entry in txn.range(range, RangeScope::All, 1024)? {
			let entry = entry?;
			results.push(migration_event_from_row(EncodedCatalogRow::view(&entry.bytes)));
		}
		Ok(results)
	}
}
