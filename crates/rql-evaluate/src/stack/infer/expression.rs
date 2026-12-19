// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		Expression,
		binary::{
			AddExpression, AndExpression, DivExpression, EqExpression, GreaterThanEqExpression,
			GreaterThanExpression, LessThanEqExpression, LessThanExpression, MulExpression,
			NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
		},
		compound::{PrefixExpression, PrefixOperator},
		reference::ColumnExpression,
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::stack::infer::{Infer, OPERATOR, State, Typed, types::column_of};

impl<'c, 'a> Infer<'c, 'a> {
	pub(crate) fn binary(&self, state: &mut State, expression: Expression) -> Result<(), ValueError> {
		let right = column_of(&state.pop()?)?;
		let left = column_of(&state.pop()?)?;
		let field = self.bound(expression, vec![("left", left), ("right", right)])?;
		state.stack.push(Typed::Column(field));
		Ok(())
	}

	pub(crate) fn prefix(&self, state: &mut State, operator: PrefixOperator) -> Result<(), ValueError> {
		let value = column_of(&state.pop()?)?;
		let expression = Expression::Prefix(PrefixExpression {
			operator,
			expression: operand("value"),
			fragment: Fragment::internal(OPERATOR),
		});
		state.stack.push(Typed::Column(self.bound(expression, vec![("value", value)])?));
		Ok(())
	}
}

pub(crate) enum Arith {
	Add,
	Sub,
	Mul,
	Div,
	Rem,
}

pub(crate) enum Compare {
	Eq,
	Ne,
	Lt,
	Le,
	Gt,
	Ge,
	And,
	Or,
	Xor,
}

pub(crate) fn arith(op: Arith) -> Expression {
	let (left, right, fragment) = (operand("left"), operand("right"), Fragment::internal(OPERATOR));
	match op {
		Arith::Add => Expression::Add(AddExpression {
			left,
			right,
			fragment,
		}),
		Arith::Sub => Expression::Sub(SubExpression {
			left,
			right,
			fragment,
		}),
		Arith::Mul => Expression::Mul(MulExpression {
			left,
			right,
			fragment,
		}),
		Arith::Div => Expression::Div(DivExpression {
			left,
			right,
			fragment,
		}),
		Arith::Rem => Expression::Rem(RemExpression {
			left,
			right,
			fragment,
		}),
	}
}

pub(crate) fn compare(op: Compare) -> Expression {
	let (left, right, fragment) = (operand("left"), operand("right"), Fragment::internal(OPERATOR));
	match op {
		Compare::Eq => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		Compare::Ne => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment,
		}),
		Compare::Lt => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		Compare::Le => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		Compare::Gt => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		Compare::Ge => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
		Compare::And => Expression::And(AndExpression {
			left,
			right,
			fragment,
		}),
		Compare::Or => Expression::Or(OrExpression {
			left,
			right,
			fragment,
		}),
		Compare::Xor => Expression::Xor(XorExpression {
			left,
			right,
			fragment,
		}),
	}
}

pub(crate) fn operand(name: &str) -> Box<Expression> {
	Box::new(Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("vm")),
		name: Fragment::internal(name),
	})))
}
