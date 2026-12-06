// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;
use reifydb_core::{
	expression::{
		Expression,
		binary::EqExpression,
		compound::{IfExpression, RecordExpression},
		constant::{AccessObjectExpression, ConstantExpression},
		reference::ColumnExpression,
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_frontend::bump::BumpBox;
use reifydb_value::fragment::Fragment;

use crate::{
	optimize::rules::optimize_tree,
	plan::logical::{EnvironmentNode, FilterNode, MapNode, tree::QueryTree},
};

fn frag(text: &str) -> Fragment {
	Fragment::internal(text)
}

fn col(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: frag("ns"),
			name: frag("t"),
		},
		name: frag(name),
	}))
}

fn qualified(name: &str) -> Expression {
	Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(frag("p")),
			name: frag(name),
		},
	})
}

fn num(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: frag(text),
	})
}

fn eq(left: Expression, right: Expression) -> Expression {
	Expression::Equal(EqExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: frag("=="),
	})
}

fn in_record(expr: Expression) -> Expression {
	eq(
		Expression::Record(RecordExpression {
			fields: vec![(frag("x"), num("1")), (frag("y"), expr)],
			fragment: frag("{}"),
		}),
		num("1"),
	)
}

fn in_else(expr: Expression) -> Expression {
	Expression::If(IfExpression {
		condition: Box::new(eq(col("a"), num("1"))),
		then_expr: Box::new(eq(col("a"), num("2"))),
		else_ifs: vec![],
		else_expr: Some(Box::new(eq(expr, num("3")))),
		fragment: frag("if"),
	})
}

fn filter_stays_above_the_map(condition: Expression) -> bool {
	let bump = Bump::new();
	let routines = Routines::empty();
	let source = BumpBox::new_in(
		QueryTree::Environment {
			node: EnvironmentNode {},
		},
		&bump,
	);
	let map = QueryTree::Map {
		node: MapNode {
			map: vec![col("a")],
			rql: String::new(),
		},
		input: Some(source),
	};
	let filter = QueryTree::Filter {
		node: FilterNode {
			condition,
			rql: String::new(),
		},
		input: BumpBox::new_in(map, &bump),
	};
	matches!(optimize_tree(&bump, &routines, filter), QueryTree::Filter { .. })
}

#[test]
fn a_qualified_column_inside_a_record_keeps_the_filter_above_the_map() {
	assert!(filter_stays_above_the_map(in_record(qualified("a"))));
}

#[test]
fn a_qualified_column_in_an_else_arm_keeps_the_filter_above_the_map() {
	assert!(filter_stays_above_the_map(in_else(qualified("a"))));
}

#[test]
fn the_same_condition_with_a_plain_column_moves_below_the_map() {
	assert!(!filter_stays_above_the_map(in_record(col("a"))));
	assert!(!filter_stays_above_the_map(in_else(col("a"))));
}
