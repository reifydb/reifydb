// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	binary::{EqExpression, InExpression},
	compound::{ListExpression, ListItems},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ColumnExpression,
};
use reifydb_value::{
	fragment::Fragment,
	value::value_type::{ValueType, field::FieldType},
};

use crate::{
	expression::context::EvalContext,
	tree::{Kind, Layout, Tree},
};

fn column() -> Box<Expression> {
	Box::new(Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: Fragment::internal("_context"),
			name: Fragment::internal("_context"),
		},
		name: Fragment::internal("v"),
	})))
}

fn number(value: usize) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(value.to_string()),
	})
}

fn bound(expression: &Expression) -> Tree {
	let layout = Layout::of_columns(vec![("v".to_string(), FieldType::from(ValueType::Int32))]);
	Tree::resolve(expression, &layout, &EvalContext::testing()).unwrap()
}

#[test]
fn an_in_list_never_copies_its_text_into_every_item() {
	// A test named after the whole list makes binding N items print and keep N x N items.
	let tree = bound(&Expression::In(InExpression {
		value: column(),
		list: Box::new(Expression::List(ListExpression {
			expressions: ListItems::Items((0..100).map(number).collect()),
			fragment: Fragment::internal("["),
		})),
		negated: false,
		fragment: Fragment::internal("in"),
	}));
	let Kind::AnyOf {
		tests,
		..
	} = &tree.root.kind
	else {
		panic!("a written list must bind to one test per item");
	};
	assert_eq!(tests.len(), 100);
	for test in tests {
		assert_eq!(test.field.0, "in");
	}
	assert_eq!(tree.name(), "in");
}

#[test]
fn a_comparison_keeps_its_printed_name() {
	// Without the printed name, an unnamed comparison in a map would lose its column name.
	let tree = bound(&Expression::Equal(EqExpression {
		left: column(),
		right: Box::new(number(1)),
		fragment: Fragment::internal("=="),
	}));
	assert_eq!(tree.name(), "v == 1");
}
