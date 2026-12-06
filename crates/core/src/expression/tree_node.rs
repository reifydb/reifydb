// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::expression::Expression;

impl Expression {
	pub fn visit<'a, F>(&'a self, mut visitor: F)
	where
		F: FnMut(&'a Expression),
	{
		visit_node(self, &mut visitor);
	}

	pub fn exists<F>(&self, mut predicate: F) -> bool
	where
		F: FnMut(&Expression) -> bool,
	{
		exists_node(self, &mut predicate)
	}
}

fn visit_node<'a, F>(expr: &'a Expression, visitor: &mut F)
where
	F: FnMut(&'a Expression),
{
	visitor(expr);
	for child in children(expr) {
		visit_node(child, visitor);
	}
}

fn exists_node<F>(expr: &Expression, predicate: &mut F) -> bool
where
	F: FnMut(&Expression) -> bool,
{
	if predicate(expr) {
		return true;
	}
	for child in children(expr) {
		if exists_node(child, predicate) {
			return true;
		}
	}
	false
}

fn children(expr: &Expression) -> Vec<&Expression> {
	match expr {
		Expression::AccessSource(_)
		| Expression::Constant(_)
		| Expression::Column(_)
		| Expression::Type(_)
		| Expression::Parameter(_)
		| Expression::Variable(_) => vec![],
		Expression::Alias(e) => vec![&e.expression],
		Expression::Cast(e) => vec![&e.expression],
		Expression::Prefix(e) => vec![&e.expression],
		Expression::IsVariant(e) => vec![&e.expression],
		Expression::FieldAccess(e) => vec![&e.object],
		Expression::Add(e) => vec![&e.left, &e.right],
		Expression::Div(e) => vec![&e.left, &e.right],
		Expression::Rem(e) => vec![&e.left, &e.right],
		Expression::Mul(e) => vec![&e.left, &e.right],
		Expression::Sub(e) => vec![&e.left, &e.right],
		Expression::GreaterThan(e) => vec![&e.left, &e.right],
		Expression::GreaterThanEqual(e) => vec![&e.left, &e.right],
		Expression::LessThan(e) => vec![&e.left, &e.right],
		Expression::LessThanEqual(e) => vec![&e.left, &e.right],
		Expression::Equal(e) => vec![&e.left, &e.right],
		Expression::NotEqual(e) => vec![&e.left, &e.right],
		Expression::And(e) => vec![&e.left, &e.right],
		Expression::Or(e) => vec![&e.left, &e.right],
		Expression::Xor(e) => vec![&e.left, &e.right],
		Expression::Between(e) => vec![&e.value, &e.lower, &e.upper],
		Expression::In(e) => vec![&e.value, &e.list],
		Expression::Contains(e) => vec![&e.value, &e.list],
		Expression::Call(e) => e.args.iter().collect(),
		Expression::Tuple(e) => e.expressions.iter().collect(),
		Expression::List(e) => e.expressions.iter().collect(),
		Expression::Map(e) => e.expressions.iter().collect(),
		Expression::Extend(e) => e.expressions.iter().collect(),
		Expression::Record(e) => e.fields.iter().map(|(_, expr)| expr).collect(),
		Expression::If(e) => {
			let mut out: Vec<&Expression> = vec![&e.condition, &e.then_expr];
			for else_if in &e.else_ifs {
				out.push(&else_if.condition);
				out.push(&else_if.then_expr);
			}
			if let Some(else_expr) = &e.else_expr {
				out.push(else_expr);
			}
			out
		}
	}
}
