// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::migration::MigrationToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateMigrationNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_migration(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateMigrationNode,
) -> Result<Variable, ValueError> {
	let migration = services.catalog.create_migration(
		txn,
		MigrationToCreate {
			name: plan.name.clone(),
			body: plan.body_source.clone(),
			rollback_body: plan.rollback_body_source.clone(),
		},
	)?;

	result_rows(&["migration", "created"], vec![vec![Value::Utf8(migration.name), Value::Bool(true)]])
}
