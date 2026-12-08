// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::vm::{exec::bound::VmOp, vm::Vm};

impl<'a> Vm<'a> {
	pub(crate) fn exec_between(&mut self, statement: &StatementContext) -> Result<(), ValueError> {
		let upper = self.pop_operand()?;
		let lower = self.pop_operand()?;
		let value = self.pop_operand()?;
		self.exec_bound_op(VmOp::Between, vec![value, lower, upper], statement)
	}

	pub(crate) fn exec_in_list(
		&mut self,
		count: u16,
		negated: bool,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let mut operands = Vec::with_capacity(count as usize + 1);
		for _ in 0..count {
			operands.push(self.pop_operand()?);
		}
		operands.push(self.pop_operand()?);
		operands.reverse();
		self.exec_bound_op(
			VmOp::In {
				negated,
			},
			operands,
			statement,
		)
	}

	pub(crate) fn exec_cast(&mut self, target: &ValueType, statement: &StatementContext) -> Result<(), ValueError> {
		let operand = self.pop_operand()?;
		self.exec_bound_op(
			VmOp::Cast,
			vec![operand, (Value::none(), FieldType::from(target.clone()))],
			statement,
		)
	}
}
