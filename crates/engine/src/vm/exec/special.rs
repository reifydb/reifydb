// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{error::diagnostic::engine::command_session_required, internal_error};
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::compiler::{CompilationResult, Compiled};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::{AssertBlockNode, DispatchNode, MigrateNode, RollbackMigrationNode};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, value_type::ValueType},
};

use crate::{
	error::EngineError,
	vm::{
		exec::call::procedure::first_unit,
		instruction::{
			ddl::migrate::{migrate::migrate_frame, rollback::rollback_frame},
			dml::dispatch::dispatch_frame,
			result::result_rows,
		},
		services::Services,
		stack::ControlFlow,
		vm::{
			Vm,
			frame::{CallFrame, CallKind, Resume},
		},
	},
};

pub(crate) struct AssertFrame {
	node: AssertBlockNode,
	units: Arc<Vec<Compiled>>,
	unit: usize,
}

impl AssertFrame {
	pub(crate) fn caught(self, error: ValueError) -> Result<Variable, ValueError> {
		match self.node.expect_error {
			true => diagnostic_result(&error.0),
			false => Err(fail_on_error(&self.node, &error)),
		}
	}
}

impl Vm {
	pub(crate) fn exec_dispatch(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &DispatchNode,
		params: &Params,
	) -> Result<(), ValueError> {
		if matches!(tx, Transaction::Query(_)) {
			return_error!(command_session_required("DISPATCH cannot run in a query"));
		}
		self.check_call_depth()?;
		let previous = Arc::clone(tx.context());
		tx.set_context(previous.with_current(self.identity));
		let dispatch = match dispatch_frame(self, services, tx, node, params, &previous) {
			Ok(dispatch) => dispatch,
			Err(error) => {
				tx.set_context(previous);
				return Err(error);
			}
		};
		self.dispatch_depth += 1;
		self.push_body_frame(Arc::from([]), CallKind::Dispatch(Box::new(dispatch)));
		Ok(())
	}

	pub(crate) fn exec_migrate(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &MigrateNode,
	) -> Result<(), ValueError> {
		let migration = migrate_frame(services, tx, node)?;
		self.check_call_depth()?;
		self.push_body_frame(Arc::from([]), CallKind::Migration(Box::new(migration)));
		Ok(())
	}

	pub(crate) fn exec_rollback_migration(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &RollbackMigrationNode,
	) -> Result<(), ValueError> {
		let migration = rollback_frame(services, tx, node)?;
		self.check_call_depth()?;
		self.push_body_frame(Arc::from([]), CallKind::Migration(Box::new(migration)));
		Ok(())
	}

	pub(crate) fn exec_assert_block(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &AssertBlockNode,
	) -> Result<(), ValueError> {
		let compiled = services.compiler.compile_exact(tx, &node.rql, inject_from_policies);
		let compiled = match (compiled, node.expect_error) {
			(Err(error), true) => return self.push_diagnostic(&error.0),
			(compiled, _) => compiled?,
		};
		let units = ready_units(compiled)?;
		self.check_call_depth()?;
		let body = first_unit(&units);
		let assert = AssertFrame {
			node: node.clone(),
			units,
			unit: 0,
		};
		self.push_body_frame(body, CallKind::Assert(Box::new(assert)));
		Ok(())
	}

	pub(crate) fn advance_assert(&mut self) -> Result<Resume, ValueError> {
		let is_returned = !self.control_flow.is_normal();
		let Some(CallFrame {
			body,
			kind: CallKind::Assert(assert),
			..
		}) = self.frames.last_mut()
		else {
			return Err(internal_error!("VM assert frame missing"));
		};
		if !is_returned && let Some(next) = assert.units.get(assert.unit + 1) {
			assert.unit += 1;
			*body = Arc::clone(&next.instructions);
			self.emitted_scalar = None;
			self.ip = 0;
			return Ok(Resume::Running);
		}
		let CallKind::Assert(assert) = self.pop_body_frame()? else {
			return Err(internal_error!("VM assert frame missing"));
		};
		if assert.node.expect_error {
			self.control_flow = ControlFlow::Normal;
			return Err(fail_on_success(&assert.node));
		}
		Ok(self.resume_caller())
	}

	fn push_diagnostic(&mut self, diagnostic: &Diagnostic) -> Result<(), ValueError> {
		let result = diagnostic_result(diagnostic)?;
		self.stack.push(result);
		Ok(())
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

fn fail_on_success(node: &AssertBlockNode) -> ValueError {
	let message = node.message.as_deref().unwrap_or("expected error but block succeeded");
	EngineError::AssertionFailed {
		fragment: Fragment::None,
		message: message.to_string(),
		expression: Some(node.rql.clone()),
	}
	.into()
}

fn fail_on_error(node: &AssertBlockNode, error: &ValueError) -> ValueError {
	let message = match node.message.as_deref() {
		None | Some("") => format!("{}", error),
		Some(message) => message.to_string(),
	};
	EngineError::AssertionFailed {
		fragment: Fragment::None,
		message,
		expression: Some(node.rql.clone()),
	}
	.into()
}
