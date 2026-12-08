// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{Expression, reference::ColumnExpression},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::{exec::bound::VmOp, vm::Vm};

impl<'a> Vm<'a> {
	pub(crate) fn exec_cmp_eq(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::CmpEq, statement)
	}

	pub(crate) fn exec_cmp_ne(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::CmpNe, statement)
	}

	pub(crate) fn exec_cmp_lt(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::CmpLt, statement)
	}

	pub(crate) fn exec_cmp_le(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::CmpLe, statement)
	}

	pub(crate) fn exec_cmp_gt(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::CmpGt, statement)
	}

	pub(crate) fn exec_cmp_ge(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::CmpGe, statement)
	}

	pub(crate) fn exec_logic_and(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::And, statement)
	}

	pub(crate) fn exec_logic_or(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Or, statement)
	}

	pub(crate) fn exec_logic_xor(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_binary_op(VmOp::Xor, statement)
	}

	pub(crate) fn exec_logic_not(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		self.exec_unary_op(VmOp::Not, statement)
	}
}

pub(crate) fn operand(name: &str) -> Box<Expression> {
	Box::new(Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("vm")),
		name: Fragment::internal(name),
	})))
}
