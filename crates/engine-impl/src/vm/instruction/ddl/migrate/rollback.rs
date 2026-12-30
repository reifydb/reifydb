// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::migration::{Migration, MigrationAction};
use reifydb_rql_plan::nodes::RollbackMigrationNode;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::{
	instruction::ddl::migrate::{MigrationFrame, require_admin_txn},
	services::Services,
};

pub(crate) fn rollback_frame(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: &RollbackMigrationNode,
) -> Result<MigrationFrame, ValueError> {
	let txn = require_admin_txn(tx, "ROLLBACK MIGRATION requires an admin transaction")?;

	let mut migrations = services.catalog.list_migrations(&mut Transaction::Admin(&mut *txn))?;
	migrations.sort_by(|a, b| b.name.cmp(&a.name));

	let events = services.catalog.list_migration_events(&mut Transaction::Admin(&mut *txn))?;

	let applied: Vec<Migration> = migrations
		.into_iter()
		.filter(|m| {
			let latest = events.iter().find(|e| e.migration_id == m.id);
			matches!(latest, Some(e) if e.action == MigrationAction::Applied)
		})
		.collect();

	let to_rollback: Vec<Migration> = if let Some(ref target) = plan.target {
		let mut result = Vec::new();
		for m in applied {
			if m.name == *target {
				break;
			}
			result.push(m);
		}
		result
	} else {
		applied.into_iter().take(1).collect()
	};

	Ok(MigrationFrame::new(to_rollback, MigrationAction::Rollback))
}
