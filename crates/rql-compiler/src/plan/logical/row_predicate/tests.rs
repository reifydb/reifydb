// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::compound::ListExpression,
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::fragment::Fragment;

use super::*;

fn make_rownum_column() -> Expression {
	let column = ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: Fragment::Internal {
				text: Arc::from("_context"),
			},
			name: Fragment::Internal {
				text: Arc::from("_context"),
			},
		},
		name: Fragment::Internal {
			text: Arc::from(ROW_NUMBER_COLUMN_NAME),
		},
	};
	Expression::Column(ColumnExpression(column))
}

fn make_constant(n: u64) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::Internal {
			text: Arc::from(n.to_string()),
		},
	})
}

#[test]
fn test_point_lookup() {
	let eq = EqExpression {
		left: Box::new(make_rownum_column()),
		right: Box::new(make_constant(42)),
		fragment: Fragment::internal("=="),
	};
	let expr = Expression::Equal(eq);

	let predicate = extract_row_predicate(&expr);
	assert_eq!(predicate, Some(RowPredicate::Point(42)));
}

#[test]
fn test_point_lookup_reversed() {
	let eq = EqExpression {
		left: Box::new(make_constant(42)),
		right: Box::new(make_rownum_column()),
		fragment: Fragment::internal("=="),
	};
	let expr = Expression::Equal(eq);

	let predicate = extract_row_predicate(&expr);
	assert_eq!(predicate, Some(RowPredicate::Point(42)));
}

#[test]
fn test_list_lookup() {
	let list = ListExpression {
		expressions: vec![make_constant(1), make_constant(5), make_constant(10)],
		fragment: Fragment::internal("[]"),
	};
	let in_expr = InExpression {
		value: Box::new(make_rownum_column()),
		list: Box::new(Expression::List(list)),
		negated: false,
		fragment: Fragment::internal("in"),
	};
	let expr = Expression::In(in_expr);

	let predicate = extract_row_predicate(&expr);
	assert_eq!(predicate, Some(RowPredicate::List(vec![1, 5, 10])));
}

#[test]
fn test_range_scan() {
	let between = BetweenExpression {
		value: Box::new(make_rownum_column()),
		lower: Box::new(make_constant(10)),
		upper: Box::new(make_constant(100)),
		fragment: Fragment::internal("between"),
	};
	let expr = Expression::Between(between);

	let predicate = extract_row_predicate(&expr);
	assert_eq!(
		predicate,
		Some(RowPredicate::Range {
			start: 10,
			end: 100
		})
	);
}

#[test]
fn test_no_rownum_returns_none() {
	let other_column = ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: Fragment::Internal {
				text: Arc::from("default"),
			},
			name: Fragment::Internal {
				text: Arc::from("users"),
			},
		},
		name: Fragment::Internal {
			text: Arc::from("id"),
		},
	};
	let eq = EqExpression {
		left: Box::new(Expression::Column(ColumnExpression(other_column))),
		right: Box::new(make_constant(42)),
		fragment: Fragment::internal("=="),
	};
	let expr = Expression::Equal(eq);

	let predicate = extract_row_predicate(&expr);
	assert_eq!(predicate, None);
}

#[test]
fn test_invalid_range_returns_none() {
	let between = BetweenExpression {
		value: Box::new(make_rownum_column()),
		lower: Box::new(make_constant(100)),
		upper: Box::new(make_constant(10)),
		fragment: Fragment::internal("between"),
	};
	let expr = Expression::Between(between);

	let predicate = extract_row_predicate(&expr);
	assert_eq!(predicate, None);
}

fn make_variable(text: &str) -> Expression {
	Expression::Variable(make_key(text))
}

fn make_key(text: &str) -> VariableExpression {
	VariableExpression {
		fragment: Fragment::internal(text),
	}
}

fn make_in(list: Vec<Expression>, negated: bool) -> Expression {
	Expression::In(InExpression {
		value: Box::new(make_rownum_column()),
		list: Box::new(Expression::List(ListExpression {
			expressions: list,
			fragment: Fragment::internal("[]"),
		})),
		negated,
		fragment: Fragment::internal("in"),
	})
}

#[test]
fn a_negated_in_is_never_a_row_lookup() {
	let constants = make_in(vec![make_constant(1), make_constant(2)], true);
	let parameters = make_in(vec![make_variable("$1"), make_constant(2)], true);

	assert_eq!(extract_row_predicate(&constants), None);
	assert_eq!(extract_row_key_predicate(&parameters), None);
}

#[test]
fn a_parameter_key_becomes_a_row_key_predicate() {
	let eq = Expression::Equal(EqExpression {
		left: Box::new(make_variable("$1")),
		right: Box::new(make_rownum_column()),
		fragment: Fragment::internal("=="),
	});
	let list = make_in(vec![make_variable("$1"), make_constant(5)], false);
	let range = Expression::Between(BetweenExpression {
		value: Box::new(make_rownum_column()),
		lower: Box::new(make_constant(100)),
		upper: Box::new(Expression::Parameter(ParameterExpression::Ordinal {
			fragment: Fragment::internal("$2"),
		})),
		fragment: Fragment::internal("between"),
	});

	assert_eq!(extract_row_key_predicate(&eq), Some(RowKeyPredicate::Point(RowKey::Variable(make_key("$1")))));
	assert_eq!(
		extract_row_key_predicate(&list),
		Some(RowKeyPredicate::List(vec![RowKey::Variable(make_key("$1")), RowKey::Constant(5)]))
	);
	assert_eq!(
		extract_row_key_predicate(&range),
		Some(RowKeyPredicate::Range {
			start: RowKey::Constant(100),
			end: RowKey::Variable(make_key("$2")),
		})
	);
}

#[test]
fn constant_keys_are_not_a_row_key_predicate() {
	let list = make_in(vec![make_constant(1), make_constant(2)], false);
	let inverted = Expression::Between(BetweenExpression {
		value: Box::new(make_rownum_column()),
		lower: Box::new(make_constant(100)),
		upper: Box::new(make_constant(10)),
		fragment: Fragment::internal("between"),
	});

	assert_eq!(extract_row_key_predicate(&list), None);
	assert_eq!(extract_row_key_predicate(&inverted), None);
}
