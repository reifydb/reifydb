// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::migration::{Migration, MigrationAction};
use reifydb_rql_plan::nodes::MigrateNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::vm::{
	instruction::ddl::migrate::{MigrationFrame, require_admin_txn},
	services::Services,
};

pub(crate) fn migrate_frame(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: &MigrateNode,
) -> Result<MigrationFrame, ValueError> {
	let txn = require_admin_txn(tx, "MIGRATE requires an admin transaction")?;
	let pending = list_pending_migrations(services, txn)?;
	let target = plan.target.as_deref();
	let to_apply = pick_migrations_to_apply(pending, target);
	Ok(MigrationFrame::new(to_apply, MigrationAction::Applied))
}

#[inline]
fn list_pending_migrations(services: &Arc<Services>, txn: &mut AdminTransaction) -> Result<Vec<Migration>, ValueError> {
	let mut migrations = services.catalog.list_migrations(&mut Transaction::Admin(&mut *txn))?;
	migrations.sort_by_key(|a| a.id);
	let events = services.catalog.list_migration_events(&mut Transaction::Admin(&mut *txn))?;
	Ok(migrations
		.into_iter()
		.filter(|m| {
			events.iter()
				.find(|e| e.migration_id == m.id)
				.map(|e| e.action != MigrationAction::Applied)
				.unwrap_or(true)
		})
		.collect())
}

#[inline]
fn pick_migrations_to_apply(pending: Vec<Migration>, target: Option<&str>) -> Vec<Migration> {
	let Some(target) = target else {
		return pending;
	};
	let mut result = Vec::new();
	for m in pending {
		let matches = m.name == target;
		result.push(m);
		if matches {
			break;
		}
	}
	result
}
