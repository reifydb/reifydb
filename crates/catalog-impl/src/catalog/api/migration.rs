// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::migration::{MigrationCatalog, MigrationToCreate};
use reifydb_model::interface::catalog::migration::{Migration, MigrationAction, MigrationEvent};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl MigrationCatalog for CatalogImpl {
	fn create_migration(
		&self,
		txn: &mut AdminTransaction,
		to_create: MigrationToCreate,
	) -> Result<Migration, ValueError> {
		CatalogImpl::create_migration(self, txn, to_create)
	}

	fn create_migration_event(
		&self,
		txn: &mut AdminTransaction,
		migration: &Migration,
		action: MigrationAction,
	) -> Result<MigrationEvent, ValueError> {
		CatalogImpl::create_migration_event(self, txn, migration, action)
	}

	fn list_migrations(&self, txn: &mut Transaction<'_>) -> Result<Vec<Migration>, ValueError> {
		CatalogImpl::list_migrations(self, txn)
	}

	fn list_migration_events(&self, txn: &mut Transaction<'_>) -> Result<Vec<MigrationEvent>, ValueError> {
		CatalogImpl::list_migration_events(self, txn)
	}

	fn find_migration_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Migration>, ValueError> {
		CatalogImpl::find_migration_by_name(self, txn, name)
	}
}
