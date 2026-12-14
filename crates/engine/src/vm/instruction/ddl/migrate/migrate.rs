// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	error::diagnostic::engine::admin_session_required,
	interface::catalog::migration::{Migration, MigrationAction},
};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::{
	compiler::{CompilationResult, Compiled, IncrementalCompilation},
	nodes::MigrateNode,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services, vm::Vm};

pub(crate) fn execute_migrate(
	vm: &mut Vm,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: MigrateNode,
) -> Result<Variable, ValueError> {
	let txn = require_admin_txn(tx)?;
	let pending = list_pending_migrations(services, txn)?;
	let target = plan.target.as_deref();
	let to_apply = pick_migrations_to_apply(pending, target);

	let applied_count = to_apply.len();
	for migration in &to_apply {
		apply_and_record_migration(vm, services, txn, migration)?;
	}
	build_applied_result(applied_count)
}

#[inline]
fn require_admin_txn<'a>(tx: &'a mut Transaction<'_>) -> Result<&'a mut AdminTransaction, ValueError> {
	match tx {
		Transaction::Admin(txn) => Ok(txn),
		Transaction::Test(t) => Ok(&mut *t.inner),
		_ => Err(ValueError(Box::new(admin_session_required("MIGRATE requires an admin transaction")))),
	}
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

fn apply_and_record_migration(
	vm: &mut Vm,
	services: &Arc<Services>,
	transaction: &mut AdminTransaction,
	migration: &Migration,
) -> Result<(), ValueError> {
	apply_migration(vm, services, transaction, migration)?;
	services.catalog.create_migration_event(transaction, migration, MigrationAction::Applied)?;
	Ok(())
}

#[inline]
fn apply_migration(
	vm: &mut Vm,
	services: &Arc<Services>,
	txn: &mut AdminTransaction,
	migration: &Migration,
) -> Result<(), ValueError> {
	let mut transaction = Transaction::Admin(&mut *txn);
	let compiled = services.compiler.compile(&mut transaction, &migration.body)?;
	match compiled {
		CompilationResult::Ready(compiled_list) => run_compiled_ready(vm, services, txn, &compiled_list),
		CompilationResult::Incremental(state) => run_compiled_incremental(vm, services, txn, state),
	}
}

#[inline]
fn run_compiled_ready(
	vm: &mut Vm,
	services: &Arc<Services>,
	txn: &mut AdminTransaction,
	compiled_list: &[Compiled],
) -> Result<(), ValueError> {
	let saved_ip = vm.ip;
	let mut migration_result = Vec::new();
	for compiled_unit in compiled_list.iter() {
		vm.ip = 0;
		vm.run(
			services,
			&mut Transaction::Admin(&mut *txn),
			&compiled_unit.instructions,
			&mut migration_result,
		)?;
	}
	vm.ip = saved_ip;
	Ok(())
}

#[inline]
fn run_compiled_incremental(
	vm: &mut Vm,
	services: &Arc<Services>,
	txn: &mut AdminTransaction,
	mut state: IncrementalCompilation,
) -> Result<(), ValueError> {
	let saved_ip = vm.ip;
	let mut migration_result = Vec::new();
	while let Some(compiled_unit) =
		services.compiler.compile_next(&mut Transaction::Admin(&mut *txn), &mut state)?
	{
		vm.ip = 0;
		vm.run(
			services,
			&mut Transaction::Admin(&mut *txn),
			&compiled_unit.instructions,
			&mut migration_result,
		)?;
	}
	vm.ip = saved_ip;
	Ok(())
}

fn build_applied_result(applied_count: usize) -> Result<Variable, ValueError> {
	result_rows(&["migrations_applied"], vec![vec![Value::Uint32(applied_count as u32)]])
}
