// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_core::internal_error;
use reifydb_evaluate::stack::Variable;
use reifydb_rql::{compiler::Compiled, instruction::Instruction};
use reifydb_runtime::context::{statement::StatementContext, transaction::TransactionContext};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::TypeConstraint};

use crate::vm::{exec::call::collect_call_result, vm::Vm};

pub(crate) const MAX_CALL_DEPTH: usize = 1024;

pub(crate) struct CallFrame {
	pub(crate) body: Arc<[Instruction]>,
	pub(crate) return_ip: usize,
	pub(crate) kind: CallKind,
	pub(crate) result: Vec<Frame>,
	pub(crate) scope_depth: usize,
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
}

impl Vm {
	pub(crate) fn check_call_depth(&self) -> Result<(), ValueError> {
		if self.frames.len() >= MAX_CALL_DEPTH {
			return Err(internal_error!("Max call depth ({}) exceeded", MAX_CALL_DEPTH));
		}
		Ok(())
	}

	pub(crate) fn push_base_frame(&mut self, body: Arc<[Instruction]>) {
		self.frames.push(CallFrame {
			body,
			return_ip: self.ip,
			kind: CallKind::Base,
			result: Vec::new(),
			scope_depth: self.symbols.scope_depth(),
			params_hidden: self.params_hidden,
			emitted_scalar: None,
			call_result_column: None,
		});
	}

	pub(crate) fn push_call_frame(&mut self, body: Arc<[Instruction]>, kind: CallKind) {
		self.frames.push(CallFrame {
			body,
			return_ip: self.ip,
			kind,
			result: Vec::new(),
			scope_depth: self.symbols.scope_depth(),
			params_hidden: self.params_hidden,
			emitted_scalar: self.emitted_scalar.take(),
			call_result_column: self.call_result_column.take(),
		});
		self.symbols.enter_scope();
		self.ip = 0;
	}

	pub(crate) fn finish_call_frame(&mut self, tx: &mut Transaction<'_>) -> Result<(), ValueError> {
		if self.advance_procedure_unit() {
			return Ok(());
		}
		let frame = self.frames.pop().ok_or_else(|| internal_error!("VM call stack underflow"))?;
		self.params_hidden = frame.params_hidden;
		let mut result = frame.result;
		let returned = collect_call_result(self, &mut result)?;
		self.leave_body(frame.return_ip, frame.emitted_scalar);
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
		}
		self.ip += 1;
		Ok(())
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

	pub(crate) fn unwind_call_frames(&mut self, tx: &mut Transaction<'_>, keep: usize) {
		while self.frames.len() > keep
			&& let Some(frame) = self.frames.pop()
		{
			self.symbols.truncate_scopes(frame.scope_depth);
			self.params_hidden = frame.params_hidden;
			self.emitted_scalar = frame.emitted_scalar;
			self.call_result_column = frame.call_result_column;
			self.ip = frame.return_ip;
			if let CallKind::Procedure {
				previous,
				..
			} = frame.kind
			{
				tx.set_context(previous);
			}
		}
	}
}
