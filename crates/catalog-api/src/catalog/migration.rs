// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::migration::{Migration, MigrationAction, MigrationEvent};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

#[derive(Debug, Clone)]
pub struct MigrationToCreate {
	pub name: String,
	pub body: String,
	pub rollback_body: Option<String>,
}

pub trait MigrationCatalog {
	fn create_migration(
		&self,
		txn: &mut AdminTransaction,
		to_create: MigrationToCreate,
	) -> Result<Migration, ValueError>;

	fn create_migration_event(
		&self,
		txn: &mut AdminTransaction,
		migration: &Migration,
		action: MigrationAction,
	) -> Result<MigrationEvent, ValueError>;

	fn list_migrations(&self, txn: &mut Transaction<'_>) -> Result<Vec<Migration>, ValueError>;

	fn list_migration_events(&self, txn: &mut Transaction<'_>) -> Result<Vec<MigrationEvent>, ValueError>;

	fn find_migration_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Migration>, ValueError>;
}
