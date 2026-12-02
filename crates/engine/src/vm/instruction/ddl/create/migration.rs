// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::migration::MigrationToCreate;
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::create::CreateMigrationNode;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn create_migration(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateMigrationNode,
) -> Result<RecordBatch, ValueError> {
	let migration = services.catalog.create_migration(
		txn,
		MigrationToCreate {
			name: plan.name.clone(),
			body: plan.body_source.clone(),
			rollback_body: plan.rollback_body_source.clone(),
		},
	)?;

	single_row([("migration", Value::Utf8(migration.name)), ("created", Value::Boolean(true))])
}
