// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::result_set::ResultSet;
use reifydb_model::internal_error;
use reifydb_rql_compiler::compiler::Compiled;
use reifydb_rql_evaluate::{
	memory::Held,
	stack::{Variable, callee::Callee},
};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_runtime::context::{statement::StatementContext, transaction::TransactionContext};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::TypeConstraint};

use crate::{
	error::EngineError,
	vm::{
		exec::{call::collect_call_result, special::AssertFrame},
		executor::symbols::populate_symbols,
		instruction::{ddl::migrate::MigrationFrame, dml::dispatch::DispatchFrame},
		services::Services,
		vm::Vm,
	},
};

pub(crate) const CALL_DEPTH_MAX: usize = 1024;

pub(crate) struct CallFrame {
	pub(crate) body: Arc<[Instruction]>,
	pub(crate) return_ip: usize,
	pub(crate) kind: CallKind,
	pub(crate) result: Vec<ResultSet>,
	pub(crate) emitted: Vec<Held>,
	pub(crate) scope_depth: usize,
	pub(crate) stack_depth: usize,
	pub(crate) params_hidden: bool,
	pub(crate) emitted_scalar: Option<(Variable, String)>,
	pub(crate) call_result_column: Option<String>,
}

pub(crate) enum CallKind {
	Base,
	Function {
		name: Fragment,
		return_type: Option<TypeConstraint>,
		statement: StatementContext,
	},
	Procedure {
		units: Arc<Vec<Compiled>>,
		unit: usize,
		previous: Arc<TransactionContext>,
	},
	Dispatch(Box<DispatchFrame>),
	Migration(Box<MigrationFrame>),
	Assert(Box<AssertFrame>),
}

pub(crate) enum Resume {
	Running,
	Finished,
}

impl Vm {
	pub(crate) fn check_call_depth(&self) -> Result<(), ValueError> {
		if self.frames.len() >= CALL_DEPTH_MAX {
			return Err(EngineError::CallDepthExceeded {
				max: CALL_DEPTH_MAX,
			}
			.into());
		}
		Ok(())
	}

	pub(crate) fn push_base_frame(&mut self, body: Arc<[Instruction]>) {
		self.frames.push(CallFrame {
			body,
			return_ip: self.ip,
			kind: CallKind::Base,
			result: Vec::new(),
			emitted: Vec::new(),
			scope_depth: self.symbols.scope_depth(),
			stack_depth: self.stack.len(),
			params_hidden: self.params_hidden,
			emitted_scalar: None,
			call_result_column: None,
		});
	}

	pub(crate) fn push_call_frame(
		&mut self,
		body: Arc<[Instruction]>,
		kind: CallKind,
		callee: Callee,
		call: &Fragment,
	) -> Result<(), ValueError> {
		self.push_body_frame(body, kind);
		self.symbols.enter_call(callee, call)
	}

	pub(crate) fn declare_request_params(&mut self) -> Result<(), ValueError> {
		populate_symbols(&mut self.symbols, Self::visible_params(&self.params, self.params_hidden))
	}

	pub(crate) fn push_body_frame(&mut self, body: Arc<[Instruction]>, kind: CallKind) {
		self.frames.push(CallFrame {
			body,
			return_ip: self.ip,
			kind,
			result: Vec::new(),
			emitted: Vec::new(),
			scope_depth: self.symbols.scope_depth(),
			stack_depth: self.stack.len(),
			params_hidden: self.params_hidden,
			emitted_scalar: self.emitted_scalar.take(),
			call_result_column: self.call_result_column.take(),
		});
		self.ip = 0;
	}

	pub(crate) fn pop_body_frame(&mut self) -> Result<CallKind, ValueError> {
		let frame = self.frames.pop().ok_or_else(|| internal_error!("VM call stack underflow"))?;
		self.symbols.truncate_scopes(frame.scope_depth);
		self.stack.truncate(frame.stack_depth);
		self.params_hidden = frame.params_hidden;
		self.emitted_scalar = frame.emitted_scalar;
		self.call_result_column = frame.call_result_column;
		self.ip = frame.return_ip;
		Ok(frame.kind)
	}

	pub(crate) fn resume_caller(&mut self) -> Resume {
		self.ip += 1;
		match self.control_flow.is_normal() {
			true => Resume::Running,
			false => Resume::Finished,
		}
	}

	pub(crate) fn finish_call_frame(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<Resume, ValueError> {
		if self.advance_procedure_unit() {
			return Ok(Resume::Running);
		}
		match self.frames.last().map(|frame| &frame.kind) {
			Some(CallKind::Dispatch(_)) => return self.advance_dispatch(services, tx),
			Some(CallKind::Migration(_)) => return self.advance_migration(services, tx),
			Some(CallKind::Assert(_)) => return self.advance_assert(),
			_ => {}
		}
		let frame = self.frames.pop().ok_or_else(|| internal_error!("VM call stack underflow"))?;
		self.params_hidden = frame.params_hidden;
		let mut result = frame.result;
		let returned = collect_call_result(self, &mut result, frame.stack_depth);
		self.symbols.truncate_scopes(frame.scope_depth + 1);
		self.symbols.exit_scope()?;
		self.stack.truncate(frame.stack_depth);
		self.emitted_scalar = frame.emitted_scalar;
		self.ip = frame.return_ip;
		match frame.kind {
			CallKind::Function {
				name,
				return_type,
				statement,
			} => {
				let coerced =
					self.coerce_return_value(returned, return_type.as_ref(), &name, &statement)?;
				self.stack.push(coerced);
			}
			CallKind::Procedure {
				previous,
				..
			} => {
				self.stack.push(returned);
				tx.set_context(previous);
			}
			CallKind::Base => return Err(internal_error!("VM base frame has no caller to return to")),
			CallKind::Dispatch(_) | CallKind::Migration(_) | CallKind::Assert(_) => {
				return Err(internal_error!("VM body frame returned as a call"));
			}
		}
		self.ip += 1;
		Ok(Resume::Running)
	}

	fn advance_procedure_unit(&mut self) -> bool {
		if !self.control_flow.is_normal() {
			return false;
		}
		let Some(CallFrame {
			body,
			kind: CallKind::Procedure {
				units,
				unit,
				..
			},
			..
		}) = self.frames.last_mut()
		else {
			return false;
		};
		let Some(next) = units.get(*unit + 1) else {
			return false;
		};
		*body = Arc::clone(&next.instructions);
		*unit += 1;
		self.ip = 0;
		true
	}

	pub(crate) fn unwind_call_frames(&mut self, tx: &mut Transaction<'_>, keep: usize, error: &ValueError) {
		while self.frames.len() > keep {
			self.with_body_tx(tx, |vm, tx| vm.unwind_top_frame(tx, error));
		}
	}

	pub(crate) fn with_body_tx<R>(
		&mut self,
		tx: &mut Transaction<'_>,
		f: impl FnOnce(&mut Self, &mut Transaction<'_>) -> R,
	) -> R {
		if self.in_migration_body(tx)
			&& let Transaction::Test(test) = tx
		{
			return f(self, &mut Transaction::Admin(&mut *test.inner));
		}
		f(self, tx)
	}

	fn in_migration_body(&self, tx: &Transaction<'_>) -> bool {
		matches!(tx, Transaction::Test(_))
			&& self.frames.iter().any(|frame| matches!(frame.kind, CallKind::Migration(_)))
	}

	pub(crate) fn unwind_top_frame(&mut self, tx: &mut Transaction<'_>, error: &ValueError) -> Option<CallKind> {
		let frame = self.frames.pop()?;
		self.symbols.truncate_scopes(frame.scope_depth);
		self.stack.truncate(frame.stack_depth);
		self.params_hidden = frame.params_hidden;
		self.emitted_scalar = frame.emitted_scalar;
		self.call_result_column = frame.call_result_column;
		self.ip = frame.return_ip;
		match &frame.kind {
			CallKind::Procedure {
				previous,
				..
			} => tx.set_context(Arc::clone(previous)),
			CallKind::Dispatch(dispatch) => {
				dispatch.record_failure(tx, error);
				tx.set_context(Arc::clone(&dispatch.previous));
				self.dispatch_depth = dispatch.dispatch_depth;
			}
			_ => {}
		}
		Some(frame.kind)
	}
}
