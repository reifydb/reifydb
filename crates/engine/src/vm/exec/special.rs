// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::internal_error;
use reifydb_evaluate::stack::Variable;
use reifydb_policy::inject_from_policies;
use reifydb_rql::{
	compiler::{CompilationResult, Compiled},
	nodes::{AssertBlockNode, DispatchNode, MigrateNode, RollbackMigrationNode},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	params::Params,
	value::{Value, value_type::ValueType},
};

use crate::{
	error::EngineError,
	vm::{
		exec::call::CallContext,
		instruction::{
			ddl::migrate::{migrate::execute_migrate, rollback::execute_rollback_migration},
			dml::dispatch::dispatch,
			result::result_rows,
		},
		services::Services,
		vm::Vm,
	},
};

impl<'a> Vm<'a> {
	pub(crate) fn exec_dispatch(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &DispatchNode,
		params: &Params,
	) -> Result<(), ValueError> {
		if matches!(tx, Transaction::Query(_)) {
			return Err(internal_error!("DISPATCH requires a command or admin transaction"));
		}
		let depth = self.dispatch_depth;
		self.dispatch_depth += 1;
		let result = dispatch(self, services, tx, node.clone(), params, depth)?;
		self.dispatch_depth -= 1;
		self.stack.push(result);
		Ok(())
	}

	pub(crate) fn exec_migrate(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &MigrateNode,
	) -> Result<(), ValueError> {
		let result = execute_migrate(self, services, tx, node.clone())?;
		self.stack.push(result);
		Ok(())
	}

	pub(crate) fn exec_rollback_migration(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &RollbackMigrationNode,
	) -> Result<(), ValueError> {
		let result = execute_rollback_migration(self, services, tx, node.clone())?;
		self.stack.push(result);
		Ok(())
	}

	pub(crate) fn exec_assert_block(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &AssertBlockNode,
	) -> Result<(), ValueError> {
		let context = CallContext {
			services,
			tx,
		};
		match node.expect_error {
			true => self.assert_block_fails(context, node),
			false => self.assert_block_passes(context, node),
		}
	}

	fn assert_block_fails(
		&mut self,
		context: CallContext<'_, '_>,
		node: &AssertBlockNode,
	) -> Result<(), ValueError> {
		let compiled =
			context.services.compiler.compile_with_policy(context.tx, &node.rql, inject_from_policies);
		match compiled {
			Err(error) => self.push_diagnostic(&error.0),
			Ok(compiled) => self.assert_run_fails(context, node, compiled),
		}
	}

	fn push_diagnostic(&mut self, diagnostic: &Diagnostic) -> Result<(), ValueError> {
		let result = diagnostic_result(diagnostic)?;
		self.stack.push(result);
		Ok(())
	}

	fn assert_run_fails(
		&mut self,
		context: CallContext<'_, '_>,
		node: &AssertBlockNode,
		compiled: CompilationResult,
	) -> Result<(), ValueError> {
		let units = ready_units(compiled)?;
		let failure = self.run_block(context, &units);
		match failure {
			Some(error) => self.push_diagnostic(&error.0),
			None => fail_on_success(node),
		}
	}

	fn run_block(&mut self, context: CallContext<'_, '_>, units: &[Compiled]) -> Option<ValueError> {
		for unit in units {
			let saved_ip = self.ip;
			self.ip = 0;
			let mut discard = Vec::new();
			let outer_emit = self.emitted_scalar.take();
			let executed = self.run(context.services, context.tx, &unit.instructions, &mut discard);
			self.emitted_scalar = outer_emit;
			self.ip = saved_ip;
			if let Err(error) = executed {
				return Some(error);
			}
		}
		None
	}

	fn assert_block_passes(
		&mut self,
		context: CallContext<'_, '_>,
		node: &AssertBlockNode,
	) -> Result<(), ValueError> {
		let compiled =
			context.services.compiler.compile_with_policy(context.tx, &node.rql, inject_from_policies)?;
		let units = ready_units(compiled)?;
		let failure = self.run_block(context, &units);
		match failure {
			Some(error) => fail_on_error(node, &error),
			None => Ok(()),
		}
	}
}

fn diagnostic_result(diag: &Diagnostic) -> Result<Variable, ValueError> {
	let optional = |text: &Option<String>| match text {
		Some(text) => Value::Utf8(text.clone()),
		None => Value::none_of(ValueType::Utf8),
	};
	result_rows(
		&["code", "message", "rql", "label", "help"],
		vec![vec![
			Value::Utf8(diag.code.clone()),
			Value::Utf8(diag.message.clone()),
			optional(&diag.rql),
			optional(&diag.label),
			optional(&diag.help),
		]],
	)
}

fn ready_units(compiled: CompilationResult) -> Result<Arc<Vec<Compiled>>, ValueError> {
	match compiled {
		CompilationResult::Ready(units) => Ok(units),
		CompilationResult::Incremental(_) => {
			Err(internal_error!("assert block does not support incremental compilation"))
		}
	}
}

fn fail_on_success(node: &AssertBlockNode) -> Result<(), ValueError> {
	let message = node.message.as_deref().unwrap_or("expected error but block succeeded");
	Err(EngineError::AssertionFailed {
		fragment: Fragment::None,
		message: message.to_string(),
		expression: Some(node.rql.clone()),
	}
	.into())
}

fn fail_on_error(node: &AssertBlockNode, error: &ValueError) -> Result<(), ValueError> {
	let message = match node.message.as_deref() {
		None | Some("") => format!("{}", error),
		Some(message) => message.to_string(),
	};
	Err(EngineError::AssertionFailed {
		fragment: Fragment::None,
		message,
		expression: Some(node.rql.clone()),
	}
	.into())
}
