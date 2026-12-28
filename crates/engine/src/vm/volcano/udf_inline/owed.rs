// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	compound::{IfExpression, PrefixOperator},
	constant::ConstantExpression,
};

#[derive(Clone)]
pub(crate) struct Owed {
	values: Vec<Expression>,
}

impl Owed {
	pub(crate) fn new(bound: &[(String, Expression)]) -> Self {
		let mut owed = Self {
			values: Vec::new(),
		};
		bound.iter().for_each(|(_, value)| owed.add(value));
		owed
	}

	pub(crate) fn add(&mut self, value: &Expression) {
		if !never_fails(value) {
			self.values.push(value.clone());
		}
	}

	pub(crate) fn is_empty(&self) -> bool {
		self.values.is_empty()
	}

	pub(crate) fn settle<'e>(&mut self, expressions: impl IntoIterator<Item = &'e Expression>) -> bool {
		let (mut owed, mut done) = (Vec::new(), Vec::new());
		let is_ordered = list_all(&self.values, &mut owed)
			&& list_all(expressions, &mut done)
			&& starts_with(&done, &owed);
		self.values.clear();
		is_ordered
	}
}

fn starts_with(done: &[&Expression], owed: &[&Expression]) -> bool {
	let mut met = 0;
	for step in done {
		match owed.get(met) {
			None => return true,
			Some(next) if next == step => met += 1,
			Some(_) if owed[..met].contains(step) => {}
			Some(_) => return false,
		}
	}
	owed[met..].iter().all(|step| owed[..met].contains(step))
}

pub(crate) fn lists_every_step(expression: &Expression) -> bool {
	list_failing(expression, &mut Vec::new())
}

pub(crate) fn never_fails(expression: &Expression) -> bool {
	let mut failing = Vec::new();
	list_failing(expression, &mut failing) && failing.is_empty()
}

fn list_failing<'e>(expression: &'e Expression, failing: &mut Vec<&'e Expression>) -> bool {
	match expression {
		Expression::Constant(_)
		| Expression::Column(_)
		| Expression::AccessSource(_)
		| Expression::Variable(_)
		| Expression::Parameter(_)
		| Expression::Alias(_) => true,
		Expression::Equal(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::NotEqual(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::LessThan(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::LessThanEqual(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::GreaterThan(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::GreaterThanEqual(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::Xor(e) => list_operands(&[&*e.left, &*e.right], failing),
		Expression::Between(e) => list_operands(&[&*e.value, &*e.lower, &*e.upper], failing),
		Expression::Tuple(e) => list_all(&e.expressions, failing),
		Expression::And(e) => list_logic(expression, &e.left, &e.right, failing),
		Expression::Or(e) => list_logic(expression, &e.left, &e.right, failing),
		Expression::In(e) => list_operands(&[&*e.value, &*e.list], failing) && never_fails(&e.list),
		Expression::If(e) => list_branches(expression, e, failing),
		Expression::Prefix(e) => {
			let is_listed = list_operands(&[&*e.expression], failing);
			if !matches!(e.operator, PrefixOperator::Not(_)) {
				failing.push(expression);
			}
			is_listed
		}
		Expression::Add(e) => list_step(expression, &[&*e.left, &*e.right], failing),
		Expression::Sub(e) => list_step(expression, &[&*e.left, &*e.right], failing),
		Expression::Mul(e) => list_step(expression, &[&*e.left, &*e.right], failing),
		Expression::Div(e) => list_step(expression, &[&*e.left, &*e.right], failing),
		Expression::Rem(e) => list_step(expression, &[&*e.left, &*e.right], failing),
		Expression::Cast(e) => list_step(expression, &[&*e.expression], failing),
		Expression::Call(e) => list_step(expression, &e.args.iter().collect::<Vec<_>>(), failing),
		_ => false,
	}
}

fn list_all<'e>(expressions: impl IntoIterator<Item = &'e Expression>, failing: &mut Vec<&'e Expression>) -> bool {
	expressions.into_iter().all(|expression| list_failing(expression, failing))
}

fn list_operands<'e>(operands: &[&'e Expression], failing: &mut Vec<&'e Expression>) -> bool {
	let before = failing.len();
	list_all(operands.iter().copied(), failing)
		&& (failing.len() == before || !operands.iter().any(|operand| holds_none(operand)))
}

fn holds_none(expression: &Expression) -> bool {
	let mut is_found = false;
	expression.visit(|node| {
		is_found |= matches!(node, Expression::Constant(ConstantExpression::None { .. }));
	});
	is_found
}

fn list_step<'e>(step: &'e Expression, operands: &[&'e Expression], failing: &mut Vec<&'e Expression>) -> bool {
	let is_listed = list_operands(operands, failing);
	failing.push(step);
	is_listed
}

fn list_branches<'e>(step: &'e Expression, branches: &'e IfExpression, failing: &mut Vec<&'e Expression>) -> bool {
	let mut inner = Vec::new();
	let others = branches.else_ifs.iter().flat_map(|else_if| [&*else_if.condition, &*else_if.then_expr]);
	let is_listed = list_failing(&branches.condition, failing)
		&& list_failing(&branches.then_expr, &mut inner)
		&& list_all(others.chain(branches.else_expr.as_deref()), &mut inner);
	if !inner.is_empty() {
		failing.push(step);
	}
	is_listed
}

fn list_logic<'e>(
	step: &'e Expression,
	left: &'e Expression,
	right: &'e Expression,
	failing: &mut Vec<&'e Expression>,
) -> bool {
	let mut inner = Vec::new();
	let is_listed = list_failing(left, failing) && list_failing(right, &mut inner);
	if !inner.is_empty() {
		failing.push(step);
	}
	is_listed
}
