// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		Expression,
		binary::{EqExpression, GreaterThanExpression, SubExpression},
		compound::{IfExpression, PrefixExpression, PrefixOperator},
		constant::{AccessObjectExpression, ConstantExpression},
		name::column_refs,
		reference::ColumnExpression,
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::fragment::Fragment;

fn frag(text: &str) -> Fragment {
	Fragment::Internal {
		text: Arc::from(text),
	}
}

fn table() -> ColumnObject {
	ColumnObject::Qualified {
		namespace: frag("ns"),
		name: frag("t"),
	}
}

fn col(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: table(),
		name: frag(name),
	}))
}

fn num(val: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: frag(val),
	})
}

fn sub(l: Expression, r: Expression) -> Expression {
	Expression::Sub(SubExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("-"),
	})
}

fn gt(l: Expression, r: Expression) -> Expression {
	Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag(">"),
	})
}

fn neg(e: Expression) -> Expression {
	Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(frag("-")),
		expression: Box::new(e),
		fragment: frag("-"),
	})
}

fn if_else(condition: Expression, then_expr: Expression, else_expr: Expression) -> Expression {
	Expression::If(IfExpression {
		condition: Box::new(condition),
		then_expr: Box::new(then_expr),
		else_ifs: vec![],
		else_expr: Some(Box::new(else_expr)),
		fragment: frag("if"),
	})
}

#[test]
fn visit_reaches_a_column_in_every_branch() {
	// A walk that skips one child kind would hide a column from push-down, so every branch must be reached.
	let expr = if_else(gt(sub(col("a"), num("1")), num("0")), col("b"), neg(col("c")));
	let mut seen = Vec::new();
	expr.visit(|e| {
		if let Expression::Column(c) = e {
			seen.push(c.0.name.text().to_string());
		}
	});
	assert_eq!(seen, vec!["a", "b", "c"]);
}

#[test]
fn column_refs_keeps_the_qualifier() {
	// p.mint and mint name different columns after a join, so the qualifier must survive.
	let qualified = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(frag("p")),
			name: frag("mint"),
		},
	});
	let expr = Expression::Equal(EqExpression {
		left: Box::new(qualified),
		right: Box::new(col("mint")),
		fragment: frag("=="),
	});
	let refs = column_refs(&expr);
	assert_eq!(refs.len(), 2);
	assert_eq!(refs[0].object, ColumnObject::Alias(frag("p")));
	assert_eq!(refs[1].object, table());
	assert!(refs.iter().all(|r| r.name.text() == "mint"));
}

#[test]
fn exists_stops_at_the_first_match() {
	// A search that asks to stop must leave every later node unvisited.
	let mut visited = 0;
	let found = sub(col("a"), col("a")).exists(|e| {
		visited += 1;
		matches!(e, Expression::Column(_))
	});
	assert!(found);
	assert_eq!(visited, 2);
}
