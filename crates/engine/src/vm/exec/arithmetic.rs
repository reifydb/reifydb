// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::error::ValueError;

use crate::vm::{exec::bound::VmOp, vm::Vm};

impl<'a> Vm<'a> {
	pub(crate) fn exec_add(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Add, statement)
	}

	pub(crate) fn exec_sub(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Sub, statement)
	}

	pub(crate) fn exec_mul(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Mul, statement)
	}

	pub(crate) fn exec_div(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Div, statement)
	}

	pub(crate) fn exec_rem(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Rem, statement)
	}

	pub(crate) fn exec_negate(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_unary_op(VmOp::Negate, statement)
	}
}
