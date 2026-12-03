// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{RuntimeErrorKind, TypeError, ValueError};

use crate::vm::{
	exec::{iterations::Iterations, mask::value_is_truthy},
	vm::Vm,
};

impl<'a> Vm<'a> {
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

	pub(crate) fn exec_enter_scope(&mut self) {
		self.symbols.enter_scope();
	}

	pub(crate) fn exec_exit_scope(&mut self) -> Result<(), ValueError> {
		self.symbols.exit_scope()?;
		Ok(())
	}

	pub(crate) fn exec_break(&mut self, exit_scopes: usize, addr: usize) -> Result<(), ValueError> {
		for _ in 0..exit_scopes {
			self.symbols.exit_scope()?;
		}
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
