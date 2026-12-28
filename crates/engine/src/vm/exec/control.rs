// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::stack::Variable;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	value::Value,
};

use crate::vm::{exec::iterations::Iterations, vm::Vm};

fn value_is_truthy(value: &Value) -> bool {
	match value {
		Value::Bool(true) => true,
		Value::Bool(false) => false,
		Value::None {
			..
		} => false,
		Value::Int8(0) | Value::Int16(0) | Value::Int32(0) | Value::Int64(0) | Value::Int128(0) => false,
		Value::Uint8(0) | Value::Uint16(0) | Value::Uint32(0) | Value::Uint64(0) | Value::Uint128(0) => false,
		Value::Int8(_) | Value::Int16(_) | Value::Int32(_) | Value::Int64(_) | Value::Int128(_) => true,
		Value::Uint8(_) | Value::Uint16(_) | Value::Uint32(_) | Value::Uint64(_) | Value::Uint128(_) => true,
		Value::Utf8(s) => !s.is_empty(),
		_ => true,
	}
}

impl Vm {
	pub(crate) fn exec_jump(&mut self, addr: usize) -> Result<(), ValueError> {
		self.iteration_count += 1;
		if self.iteration_count > Iterations::MAX.iterations() {
			return Err(TypeError::Runtime {
				kind: RuntimeErrorKind::MaxIterationsExceeded {
					limit: Iterations::MAX.iterations(),
				},
				message: format!(
					"Loop exceeded maximum iteration limit of {}",
					Iterations::MAX.iterations()
				),
			}
			.into());
		}
		self.ip = addr;
		Ok(())
	}

	pub(crate) fn exec_jump_if_false_pop(&mut self, addr: usize) -> Result<bool, ValueError> {
		let value = self.pop_value()?;
		if !value_is_truthy(&value) {
			self.ip = addr;
			Ok(true)
		} else {
			Ok(false)
		}
	}

	pub(crate) fn exec_jump_if_true_pop(&mut self, addr: usize) -> Result<bool, ValueError> {
		let value = self.pop_value()?;
		if value_is_truthy(&value) {
			self.ip = addr;
			Ok(true)
		} else {
			Ok(false)
		}
	}

	pub(crate) fn exec_skip_right(&mut self, on: bool, addr: usize) -> Result<bool, ValueError> {
		let is_decided = matches!(
			self.stack.peek(),
			Some(Variable::Scalar {
				value: Value::Bool(left),
				..
			}) if *left == on
		);
		if is_decided {
			self.ip = addr;
		}
		Ok(is_decided)
	}

	pub(crate) fn exec_enter_scope(&mut self) {
		self.symbols.enter_scope();
	}

	pub(crate) fn exec_exit_scope(&mut self) -> Result<(), ValueError> {
		self.symbols.exit_scope()?;
		Ok(())
	}

	pub(crate) fn exec_break(&mut self, exit_scopes: usize, addr: usize) -> Result<(), ValueError> {
		for _ in 1..exit_scopes {
			self.symbols.exit_scope()?;
		}
		self.symbols.exit_scope_keeping_new_names()?;
		self.ip = addr;
		Ok(())
	}

	pub(crate) fn exec_continue(&mut self, exit_scopes: usize, addr: usize) -> Result<(), ValueError> {
		for _ in 0..exit_scopes {
			self.symbols.exit_scope()?;
		}
		self.ip = addr;
		Ok(())
	}
}
