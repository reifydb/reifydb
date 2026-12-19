// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::internal_error;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	stack::{Variable, is_untyped_scalar},
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::field::FieldType},
};

use crate::vm::{exec::bound::VmOp, vm::Vm};

impl Vm {
	pub(crate) fn pop_operand(&mut self) -> Result<(Value, FieldType), ValueError> {
		match self.stack.pop()? {
			Variable::Scalar {
				value,
				field_type,
			} => Ok((value, field_type)),
			Variable::Closure(_) => Ok((Value::none(), FieldType::optional_any())),
			Variable::Rows {
				..
			}
			| Variable::ForIterator {
				..
			} => Err(internal_error!("Expected scalar value on stack")),
		}
	}

	pub(crate) fn exec_binary_op(&mut self, op: VmOp, statement: &StatementContext) -> Result<(), ValueError> {
		let right = self.pop_operand()?;
		let left = self.pop_operand()?;
		let operands = vec![left, right];
		self.exec_bound_op(op, operands, statement)
	}

	pub(crate) fn exec_unary_op(&mut self, op: VmOp, statement: &StatementContext) -> Result<(), ValueError> {
		let operand = self.pop_operand()?;
		let operands = vec![operand];
		self.exec_bound_op(op, operands, statement)
	}

	pub(crate) fn exec_bound_op(
		&mut self,
		op: VmOp,
		operands: Vec<(Value, FieldType)>,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let ctx = EvalContext {
			params: Self::visible_params(&self.params, self.params_hidden),
			symbols: &self.symbols,
			routines: &self.services.routines,
			runtime_context: &self.services.runtime_context,
			statement,
			identity: self.identity,
			target: None,
			take: None,
		};
		let untyped: Vec<bool> =
			operands.iter().map(|(value, field_type)| is_untyped_scalar(value, field_type)).collect();
		let (values, types): (Vec<Value>, Vec<FieldType>) = operands.into_iter().unzip();
		let bound = self.ops.bound(op, &types, &untyped, &ctx)?;
		let value = bound.eval(&values, statement)?;
		let field_type = bound.field_type()?;
		self.stack.push(Variable::typed_scalar(value, field_type));
		Ok(())
	}
}
