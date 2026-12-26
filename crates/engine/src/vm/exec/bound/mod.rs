// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::once;

use reifydb_codec::row::{layout::RowLayout, view::RowSlot};
use reifydb_model::internal_error;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	tree::{Layout, Tree, row::overlay_row, typed::TypedTree},
};
use reifydb_rql_expression::{
	Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression, GreaterThanEqExpression,
		GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression, MulExpression,
		NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{PrefixExpression, PrefixOperator, TupleExpression},
	constant::{CastExpression, TypeExpression},
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::vm::exec::comparison::operand;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VmOp {
	CmpEq,
	CmpNe,
	CmpLt,
	CmpLe,
	CmpGt,
	CmpGe,
	And,
	Or,
	Xor,
	Not,
	Add,
	Sub,
	Mul,
	Div,
	Rem,
	Negate,
	Cast,
	Between,
	In {
		negated: bool,
	},
}

pub(crate) struct BoundOp {
	op: VmOp,
	operands: Vec<FieldType>,
	untyped: Vec<bool>,
	tree: Tree,
	reads: Vec<RowSlot>,
	typed: Option<TypedTree>,
}

pub(crate) struct BoundOps {
	bound: Vec<BoundOp>,
}

impl BoundOps {
	pub(crate) fn new() -> Self {
		Self {
			bound: Vec::new(),
		}
	}

	pub(crate) fn bound(
		&mut self,
		op: VmOp,
		operands: &[FieldType],
		untyped: &[bool],
		ctx: &EvalContext,
	) -> Result<&BoundOp, ValueError> {
		if let Some(index) = self.find_position(op, operands, untyped) {
			return Ok(&self.bound[index]);
		}
		let bound = BoundOp::bind(op, operands, untyped, ctx)?;
		let added = self.add(bound);
		Ok(added)
	}

	fn find_position(&self, op: VmOp, operands: &[FieldType], untyped: &[bool]) -> Option<usize> {
		self.bound.iter().position(|bound| bound.is_bound_to(op, operands, untyped))
	}

	fn add(&mut self, bound: BoundOp) -> &BoundOp {
		self.bound.push(bound);
		&self.bound[self.bound.len() - 1]
	}
}

impl BoundOp {
	fn is_bound_to(&self, op: VmOp, operands: &[FieldType], untyped: &[bool]) -> bool {
		self.op == op && self.operands.as_slice() == operands && self.untyped.as_slice() == untyped
	}

	fn bind(op: VmOp, operands: &[FieldType], untyped: &[bool], ctx: &EvalContext) -> Result<Self, ValueError> {
		let names = operand_names(op, operands);
		let layout = operand_layout(&names, operands)?;
		let resolved = resolved_layout(&layout, untyped);
		let expression = expression(op, operands, &names);
		let tree = Tree::resolve(&expression, &resolved, ctx)?;
		let reads = read_slots(op, operands, &tree, &layout)?;
		let operands = operands.to_vec();
		let untyped = untyped.to_vec();
		let typed = tree.typed(&reads);
		let bound = Self {
			op,
			operands,
			untyped,
			typed,
			tree,
			reads,
		};
		Ok(bound)
	}

	pub(crate) fn eval(&self, values: &[Value], statement: &StatementContext) -> Result<Value, ValueError> {
		let row = overlay_row(values.iter().cloned());
		if let Some(typed) = &self.typed {
			return typed.eval(&row);
		}
		self.tree.eval(&overlay_row(self.reads.iter().map(|slot| row.value(*slot))), statement)
	}

	pub(crate) fn field_type(&self) -> Result<FieldType, ValueError> {
		self.tree.field_type()
	}
}

fn operand_names(op: VmOp, operands: &[FieldType]) -> Vec<String> {
	match op {
		VmOp::Between => vec!["value".to_string(), "lower".to_string(), "upper".to_string()],
		VmOp::In {
			..
		} => once("value".to_string())
			.chain((0..operands.len().saturating_sub(1)).map(|index| format!("item{index}")))
			.collect(),
		_ => vec!["left".to_string(), "right".to_string()],
	}
}

fn operand_layout(names: &[String], operands: &[FieldType]) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(names.iter().cloned().zip(operands.iter().cloned()))
}

fn resolved_layout(layout: &RowLayout, untyped: &[bool]) -> Layout<'static> {
	Layout::of_operands(
		layout.columns()
			.iter()
			.zip(untyped)
			.map(|(column, untyped)| (column.name.clone(), column.field_type.clone(), *untyped))
			.collect(),
	)
}

fn expression(op: VmOp, operands: &[FieldType], names: &[String]) -> Expression {
	let binary = |name: &str| (operand("left"), operand("right"), Fragment::internal(name));
	let prefix = |operator: PrefixOperator, name: &str| {
		Expression::Prefix(PrefixExpression {
			operator,
			expression: operand("left"),
			fragment: Fragment::internal(name),
		})
	};
	match op {
		VmOp::CmpEq => {
			let (left, right, fragment) = binary("vm_cmp");
			Expression::Equal(EqExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::CmpNe => {
			let (left, right, fragment) = binary("vm_cmp");
			Expression::NotEqual(NotEqExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::CmpLt => {
			let (left, right, fragment) = binary("vm_cmp");
			Expression::LessThan(LessThanExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::CmpLe => {
			let (left, right, fragment) = binary("vm_cmp");
			Expression::LessThanEqual(LessThanEqExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::CmpGt => {
			let (left, right, fragment) = binary("vm_cmp");
			Expression::GreaterThan(GreaterThanExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::CmpGe => {
			let (left, right, fragment) = binary("vm_cmp");
			Expression::GreaterThanEqual(GreaterThanEqExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::And => {
			let (left, right, fragment) = binary("vm_logic");
			Expression::And(AndExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Or => {
			let (left, right, fragment) = binary("vm_logic");
			Expression::Or(OrExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Xor => {
			let (left, right, fragment) = binary("vm_logic");
			Expression::Xor(XorExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Add => {
			let (left, right, fragment) = binary("vm_add");
			Expression::Add(AddExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Sub => {
			let (left, right, fragment) = binary("vm_sub");
			Expression::Sub(SubExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Mul => {
			let (left, right, fragment) = binary("vm_mul");
			Expression::Mul(MulExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Div => {
			let (left, right, fragment) = binary("vm_div");
			Expression::Div(DivExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Rem => {
			let (left, right, fragment) = binary("vm_rem");
			Expression::Rem(RemExpression {
				left,
				right,
				fragment,
			})
		}
		VmOp::Not => prefix(PrefixOperator::Not(Fragment::internal("vm_not")), "vm_not"),
		VmOp::Negate => prefix(PrefixOperator::Minus(Fragment::internal("vm_negate")), "vm_negate"),
		VmOp::Cast => {
			let fragment = Fragment::internal("vm_cast");
			Expression::Cast(CastExpression {
				expression: operand("left"),
				to: TypeExpression {
					fragment: fragment.clone(),
					ty: operands
						.get(1)
						.map(|right| right.value_type.clone())
						.unwrap_or(ValueType::Any),
					optional: operands.get(1).is_some_and(|right| right.optional),
					constraint: None,
				},
				fragment,
			})
		}
		VmOp::Between => Expression::Between(BetweenExpression {
			value: operand("value"),
			lower: operand("lower"),
			upper: operand("upper"),
			fragment: Fragment::internal("vm_between"),
		}),
		VmOp::In {
			negated,
		} => {
			let fragment = Fragment::internal("vm_in_list");
			Expression::In(InExpression {
				value: operand("value"),
				list: Box::new(Expression::Tuple(TupleExpression {
					expressions: names.iter().skip(1).map(|name| *operand(name)).collect(),
					fragment: fragment.clone(),
				})),
				negated,
				fragment,
			})
		}
	}
}

fn read_slots(op: VmOp, operands: &[FieldType], tree: &Tree, layout: &RowLayout) -> Result<Vec<RowSlot>, ValueError> {
	tree.reads()
		.iter()
		.map(|index| match layout.columns().get(*index) {
			Some(column) => Ok(column.slot),
			None => Err(internal_error!("{:?} reads operand {} of {}", op, index, operands.len())),
		})
		.collect()
}

#[cfg(test)]
mod tests;
