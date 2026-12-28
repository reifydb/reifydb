// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[allow(clippy::module_inception)]
pub mod migrate;
pub mod rollback;

use std::sync::Arc;

use reifydb_catalog::error::CatalogError;
use reifydb_model::{
	error::diagnostic::engine::admin_session_required,
	interface::catalog::migration::{Migration, MigrationAction},
	internal_error,
};
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::compiler::{CompilationResult, Compiled, IncrementalCompilation};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::instruction::Instruction;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use crate::vm::{
	instruction::result::result_rows,
	services::Services,
	vm::{
		Vm,
		frame::{CallFrame, CallKind, Resume},
	},
};

pub(crate) struct MigrationFrame {
	migrations: Vec<Migration>,
	action: MigrationAction,
	next: usize,
	running: Option<MigrationUnits>,
}

enum MigrationUnits {
	Ready {
		units: Arc<Vec<Compiled>>,
		next: usize,
	},
	Incremental(IncrementalCompilation),
}

impl MigrationFrame {
	pub(crate) fn new(migrations: Vec<Migration>, action: MigrationAction) -> Self {
		Self {
			migrations,
			action,
			next: 0,
			running: None,
		}
	}

	fn body<'a>(&self, migration: &'a Migration) -> Result<&'a str, ValueError> {
		match self.action {
			MigrationAction::Applied => Ok(&migration.body),
			MigrationAction::Rollback => match &migration.rollback_body {
				Some(body) if !body.is_empty() => Ok(body),
				_ => Err(CatalogError::MigrationNoRollbackBody {
					name: migration.name.clone(),
					fragment: Fragment::None,
				}
				.into()),
			},
		}
	}

	fn result(&self) -> Result<Variable, ValueError> {
		let column = match self.action {
			MigrationAction::Applied => "migrations_applied",
			MigrationAction::Rollback => "migrations_rolled_back",
		};
		result_rows(&[column], vec![vec![Value::Uint32(self.migrations.len() as u32)]])
	}
}

impl MigrationUnits {
	fn next_unit(
		&mut self,
		services: &Arc<Services>,
		txn: &mut AdminTransaction,
	) -> Result<Option<Arc<[Instruction]>>, ValueError> {
		match self {
			MigrationUnits::Ready {
				units,
				next,
			} => {
				let unit = units.get(*next).map(|unit| Arc::clone(&unit.instructions));
				*next += 1;
				Ok(unit)
			}
			MigrationUnits::Incremental(state) => Ok(services
				.compiler
				.compile_next(&mut Transaction::Admin(&mut *txn), state, &inject_from_policies)?
				.map(|unit| unit.instructions)),
		}
	}
}

fn admin_required(action: MigrationAction) -> &'static str {
	match action {
		MigrationAction::Applied => "MIGRATE requires an admin transaction",
		MigrationAction::Rollback => "ROLLBACK MIGRATION requires an admin transaction",
	}
}

#[inline]
pub(crate) fn require_admin_txn<'a>(
	tx: &'a mut Transaction<'_>,
	message: &str,
) -> Result<&'a mut AdminTransaction, ValueError> {
	match tx {
		Transaction::Admin(txn) => Ok(txn),
		Transaction::Test(t) => Ok(&mut *t.inner),
		_ => Err(ValueError(Box::new(admin_session_required(message)))),
	}
}

impl Vm {
	pub(crate) fn advance_migration(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<Resume, ValueError> {
		let action = match self.frames.last() {
			Some(CallFrame {
				kind: CallKind::Migration(migration),
				..
			}) => migration.action,
			_ => return Err(internal_error!("VM migration frame missing")),
		};
		let txn = require_admin_txn(tx, admin_required(action))?;
		loop {
			let returned = self.take_returned().is_some();
			let Some(CallFrame {
				body,
				kind: CallKind::Migration(migration),
				scope_depth,
				..
			}) = self.frames.last_mut()
			else {
				return Err(internal_error!("VM migration frame missing"));
			};
			if let Some(running) = &mut migration.running {
				if !returned && let Some(unit) = running.next_unit(services, txn)? {
					*body = unit;
					self.ip = 0;
					return Ok(Resume::Running);
				}
				let finished = &migration.migrations[migration.next - 1];
				services.catalog.create_migration_event(txn, finished, migration.action)?;
				migration.running = None;
				self.symbols.truncate_scopes(*scope_depth);
			}
			let Some(next) = migration.migrations.get(migration.next) else {
				break;
			};
			let source = migration.body(next)?;
			let compiled = services.compiler.compile_exact(
				&mut Transaction::Admin(&mut *txn),
				source,
				inject_from_policies,
			)?;
			migration.next += 1;
			migration.running = Some(match compiled {
				CompilationResult::Ready(units) => MigrationUnits::Ready {
					units,
					next: 0,
				},
				CompilationResult::Incremental(state) => MigrationUnits::Incremental(state),
			});
			self.symbols.enter_call_scope();
			self.declare_request_params()?;
		}
		let CallKind::Migration(migration) = self.pop_body_frame()? else {
			return Err(internal_error!("VM migration frame missing"));
		};
		self.stack.push(migration.result()?);
		Ok(self.resume_caller())
	}
}

#[cfg(test)]
mod tests;
