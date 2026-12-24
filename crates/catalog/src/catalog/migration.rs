// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::{CatalogTrackMigrationChangeOperations, CatalogTrackMigrationEventChangeOperations},
	migration::{Migration, MigrationAction, MigrationEvent, migration_hash},
};
use reifydb_transaction::{
	change::TransactionalMigrationChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment, util::hash::Hash128};
use tracing::instrument;

use crate::{
	CatalogStore, catalog::Catalog, error::CatalogError,
	store::migration::create::MigrationToCreate as StoreMigrationToCreate,
};

#[derive(Debug, Clone)]
pub struct MigrationToCreate {
	pub name: String,
	pub body: String,
	pub rollback_body: Option<String>,
}

impl Catalog {
	#[instrument(name = "catalog::migration::create", level = "info", skip(self, txn, to_create))]
	pub fn create_migration(
		&self,
		txn: &mut AdminTransaction,
		to_create: MigrationToCreate,
	) -> Result<Migration, ValueError> {
		let new_hash = migration_hash(&to_create.body, to_create.rollback_body.as_deref());

		if let Some(existing) = txn.find_migration_by_name(&to_create.name).cloned() {
			return reconcile(to_create.name, existing, new_hash);
		}
		if let Some(existing) =
			CatalogStore::find_migration_by_name(&mut Transaction::Admin(&mut *txn), &to_create.name)?
		{
			return reconcile(to_create.name, existing, new_hash);
		}

		let migration = CatalogStore::create_migration(
			txn,
			StoreMigrationToCreate {
				name: to_create.name,
				body: to_create.body,
				rollback_body: to_create.rollback_body,
				hash: new_hash,
			},
		)?;
		txn.track_migration_created(migration.clone())?;
		Ok(migration)
	}

	#[instrument(name = "catalog::migration::create_event", level = "info", skip(self, txn, migration))]
	pub fn create_migration_event(
		&self,
		txn: &mut AdminTransaction,
		migration: &Migration,
		action: MigrationAction,
	) -> Result<MigrationEvent, ValueError> {
		let event = CatalogStore::create_migration_event(txn, migration, action)?;
		txn.track_migration_event_created(event.clone())?;
		Ok(event)
	}

	pub fn list_migrations(&self, txn: &mut Transaction<'_>) -> Result<Vec<Migration>, ValueError> {
		CatalogStore::list_migrations(txn)
	}

	pub fn list_migration_events(&self, txn: &mut Transaction<'_>) -> Result<Vec<MigrationEvent>, ValueError> {
		CatalogStore::list_migration_events(txn)
	}

	pub fn find_migration_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Migration>, ValueError> {
		CatalogStore::find_migration_by_name(txn, name)
	}
}

fn reconcile(name: String, existing: Migration, new_hash: Hash128) -> Result<Migration, ValueError> {
	if existing.hash == new_hash {
		return Ok(existing);
	}
	Err(CatalogError::MigrationHashMismatch {
		name,
		expected: existing.hash,
		actual: new_hash,
		expected_hex: existing.hash.to_hex_string_prefixed(),
		actual_hex: new_hash.to_hex_string_prefixed(),
		fragment: Fragment::None,
	}
	.into())
}
