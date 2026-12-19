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
		compound::{ElseIfExpression, IfExpression},
		constant::ConstantExpression,
		reference::ColumnExpression,
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_rql_compiler::instruction::Instruction;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};

use crate::vm::volcano::udf_inline::Path;

pub(crate) fn pop_many(path: &mut Path, count: usize) -> Option<Vec<Expression>> {
	if path.stack.len() < count {
		return None;
	}
	Some(path.stack.split_off(path.stack.len() - count))
}

pub(crate) fn parameter_column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("")),
		name: Fragment::internal(name),
	}))
}

pub(crate) fn none_constant(fragment: &Fragment) -> Expression {
	Expression::Constant(ConstantExpression::None {
		fragment: fragment.clone(),
	})
}

pub(crate) fn constant(value: &Value, fragment: &Fragment) -> Option<Expression> {
	match value {
		Value::None {
			inner: ValueType::Any,
		} => untyped_none(fragment),
		_ => literal(value),
	}
}

fn untyped_none(fragment: &Fragment) -> Option<Expression> {
	let none = none_constant(fragment);
	Some(none)
}

fn literal(value: &Value) -> Option<Expression> {
	let text = Fragment::internal(match value {
		Value::Utf8(text) => text.clone(),
		other => other.to_string(),
	});
	let candidate = match value {
		Value::Bool(_) => ConstantExpression::Bool {
			fragment: text,
		},
		Value::Int8(_)
		| Value::Int16(_)
		| Value::Int32(_)
		| Value::Int64(_)
		| Value::Int128(_)
		| Value::Uint128(_)
		| Value::Decimal(_) => ConstantExpression::Number {
			fragment: text,
		},
		Value::Utf8(_) => ConstantExpression::Text {
			fragment: text,
		},
		_ => return None,
	};
	match candidate.to_value() {
		Ok(round_trip) if round_trip == *value => Some(Expression::Constant(candidate)),
		_ => None,
	}
}

pub(crate) fn binary(
	instruction: &Instruction,
	left: Expression,
	right: Expression,
	fragment: &Fragment,
) -> Option<Expression> {
	let (left, right, fragment) = (Box::new(left), Box::new(right), fragment.clone());
	Some(match instruction {
		Instruction::Add => Expression::Add(AddExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Sub => Expression::Sub(SubExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Mul => Expression::Mul(MulExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Div => Expression::Div(DivExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Rem => Expression::Rem(RemExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpEq => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpNe => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpLt => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpLe => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpGt => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpGe => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::LogicAnd => Expression::And(AndExpression {
			left,
			right,
			fragment,
		}),
		Instruction::LogicOr => Expression::Or(OrExpression {
			left,
			right,
			fragment,
		}),
		Instruction::LogicXor => Expression::Xor(XorExpression {
			left,
			right,
			fragment,
		}),
		_ => return None,
	})
}

pub(crate) fn conditional(
	condition: Expression,
	then: Expression,
	otherwise: Expression,
	fragment: &Fragment,
) -> Expression {
	let otherwise = match otherwise {
		Expression::Constant(ConstantExpression::None {
			..
		}) => None,
		Expression::If(nested) => {
			let mut else_ifs = vec![ElseIfExpression {
				condition: nested.condition,
				then_expr: nested.then_expr,
				fragment: nested.fragment,
			}];
			else_ifs.extend(nested.else_ifs);
			return Expression::If(IfExpression {
				condition: Box::new(condition),
				then_expr: Box::new(then),
				else_ifs,
				else_expr: nested.else_expr,
				fragment: fragment.clone(),
			});
		}
		other => Some(Box::new(other)),
	};
	Expression::If(IfExpression {
		condition: Box::new(condition),
		then_expr: Box::new(then),
		else_ifs: Vec::new(),
		else_expr: otherwise,
		fragment: fragment.clone(),
	})
}
