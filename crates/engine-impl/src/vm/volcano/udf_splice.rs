// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{Expression, binary::BetweenExpression, compound::IfExpression};
use reifydb_value::fragment::Fragment;

pub(crate) fn splice_columns(expr: &Expression, spliced: &[(String, Expression)]) -> Expression {
	let mut copy = expr.clone();
	splice_into(&mut copy, spliced);
	copy
}

fn splice_into(expr: &mut Expression, spliced: &[(String, Expression)]) {
	match expr {
		Expression::Column(_) => replace_column(expr, spliced),
		Expression::Call(e) => splice_all(&mut e.args, spliced),

		Expression::Add(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Sub(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Mul(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Div(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Rem(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::GreaterThan(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::GreaterThanEqual(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::LessThan(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::LessThanEqual(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Equal(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::NotEqual(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::And(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Or(e) => splice_pair(&mut e.left, &mut e.right, spliced),
		Expression::Xor(e) => splice_pair(&mut e.left, &mut e.right, spliced),

		Expression::Between(e) => splice_between(e, spliced),
		Expression::In(e) => splice_pair(&mut e.value, &mut e.list, spliced),
		Expression::Contains(e) => splice_pair(&mut e.value, &mut e.list, spliced),
		Expression::Cast(e) => splice_into(&mut e.expression, spliced),
		Expression::Prefix(e) => splice_into(&mut e.expression, spliced),
		Expression::Alias(e) => splice_into(&mut e.expression, spliced),
		Expression::If(e) => splice_if(e, spliced),
		Expression::FieldAccess(e) => splice_into(&mut e.object, spliced),

		Expression::Tuple(e) => splice_all(&mut e.expressions, spliced),
		Expression::List(e) => splice_all(e.expressions.items_mut(), spliced),
		Expression::Map(e) => splice_all(&mut e.expressions, spliced),
		Expression::Extend(e) => splice_all(&mut e.expressions, spliced),
		Expression::Record(e) => splice_fields(&mut e.fields, spliced),

		Expression::LiftedLiteral(_) => {
			panic!("a lifted literal reached the engine before the copy step restored it")
		}
		Expression::Constant(_)
		| Expression::AccessSource(_)
		| Expression::Parameter(_)
		| Expression::Variable(_)
		| Expression::IsVariant(_) => (),
	}
}

fn replace_column(expr: &mut Expression, spliced: &[(String, Expression)]) {
	let Expression::Column(column) = expr else {
		return;
	};
	if let Some((_, expression)) = spliced.iter().find(|(name, _)| name.as_str() == column.0.name.text()) {
		*expr = expression.clone();
	}
}

fn splice_all(exprs: &mut [Expression], spliced: &[(String, Expression)]) {
	for expr in exprs {
		splice_into(expr, spliced);
	}
}

fn splice_pair(left: &mut Expression, right: &mut Expression, spliced: &[(String, Expression)]) {
	splice_into(left, spliced);
	splice_into(right, spliced);
}

fn splice_between(between: &mut BetweenExpression, spliced: &[(String, Expression)]) {
	splice_into(&mut between.value, spliced);
	splice_into(&mut between.lower, spliced);
	splice_into(&mut between.upper, spliced);
}

fn splice_if(branches: &mut IfExpression, spliced: &[(String, Expression)]) {
	splice_pair(&mut branches.condition, &mut branches.then_expr, spliced);
	for else_if in &mut branches.else_ifs {
		splice_pair(&mut else_if.condition, &mut else_if.then_expr, spliced);
	}
	if let Some(otherwise) = &mut branches.else_expr {
		splice_into(otherwise, spliced);
	}
}

fn splice_fields(fields: &mut [(Fragment, Expression)], spliced: &[(String, Expression)]) {
	for (_, expression) in fields {
		splice_into(expression, spliced);
	}
}
