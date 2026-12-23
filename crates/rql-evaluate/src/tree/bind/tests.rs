// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	binary::{EqExpression, InExpression},
	compound::{ListExpression, ListItems, PrefixExpression, PrefixOperator},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ColumnExpression,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::context::EvalContext,
	tree::{Kind, Layout, Members, Node, Tree},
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
			expressions: ListItems::Items((0..100).map(number).chain([*column()]).collect()),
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
	assert_eq!(tests.len(), 101);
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

fn negative(value: usize) -> Expression {
	Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(Fragment::internal("-")),
		expression: Box::new(number(value)),
		fragment: Fragment::internal("-"),
	})
}

fn bound_list(column_type: ValueType, items: Vec<Expression>) -> Tree {
	let layout = Layout::of_columns(vec![("v".to_string(), FieldType::from(column_type))]);
	let expression = Expression::In(InExpression {
		value: column(),
		list: Box::new(Expression::List(ListExpression {
			expressions: ListItems::Items(items),
			fragment: Fragment::internal("["),
		})),
		negated: false,
		fragment: Fragment::internal("in"),
	});
	Tree::resolve(&expression, &layout, &EvalContext::testing()).unwrap()
}

fn set_of(node: &Node) -> (ValueType, Vec<Value>) {
	let Kind::Member {
		members: Members::Values {
			target,
			items,
		},
		..
	} = &node.kind
	else {
		panic!("a list of plain values must bind to a set");
	};
	let mut items = items.iter().cloned().collect::<Vec<_>>();
	items.sort();
	(target.clone(), items)
}

#[test]
fn a_list_of_plain_values_binds_to_one_set() {
	// Without the set every row walks the whole list; a negative number must not push the list off the set.
	let tree = bound_list(ValueType::Int32, vec![number(1), negative(5), number(300)]);
	assert_eq!(set_of(&tree.root), (ValueType::Int32, vec![Value::Int32(-5), Value::Int32(1), Value::Int32(300)]));
}

#[test]
fn a_list_of_mixed_sizes_binds_to_one_set_per_compare_type() {
	// One large number must never push the small ones back to one comparison per item.
	let tree = bound_list(ValueType::Int16, vec![number(1), number(40_000), number(2), number(50_000)]);
	let Kind::AnyOf {
		tests,
		negated: false,
	} = &tree.root.kind
	else {
		panic!("two compare types must bind to two sets");
	};
	assert_eq!(
		tests.iter().map(set_of).collect::<Vec<_>>(),
		vec![
			(ValueType::Int16, vec![Value::Int16(1), Value::Int16(2)]),
			(ValueType::Int32, vec![Value::Int32(40_000), Value::Int32(50_000)]),
		]
	);
}
