// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::column::ColumnId,
	},
	value::stats::BoundOp,
};
use reifydb_rql_expression::{
	Expression,
	binary::{
		AndExpression, EqExpression, GreaterThanEqExpression, GreaterThanExpression, LessThanEqExpression,
		LessThanExpression, OrExpression,
	},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_plan::nodes::{ColumnBoundNode, ColumnBoundValue};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, dictionary::DictionaryId,
		temporal::parse::datetime::parse_datetime, value_type::ValueType,
	},
};

use super::extract_column_bounds;

const OPS: [BoundOp; 5] =
	[BoundOp::Equal, BoundOp::LessThan, BoundOp::LessThanEqual, BoundOp::GreaterThan, BoundOp::GreaterThanEqual];

fn col(name: &str, ty: ValueType) -> Column {
	Column {
		id: ColumnId(1),
		name: name.to_string(),
		constraint: TypeConstraint::of(ty),
		properties: Vec::new(),
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	}
}

fn columns() -> Vec<Column> {
	vec![
		col("block_number", ValueType::Uint64),
		col("block_time", ValueType::DateTime),
		col("price", ValueType::Float64),
		col("flag", ValueType::Bool),
		Column {
			dictionary_id: Some(DictionaryId(3)),
			..col("symbol", ValueType::Utf8)
		},
	]
}

fn column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("s")),
		name: Fragment::internal(name),
	}))
}

fn number(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(text),
	})
}

fn temporal(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Temporal {
		fragment: Fragment::internal(text),
	})
}

fn compare(op: BoundOp, left: Expression, right: Expression) -> Expression {
	let (left, right, fragment) = (Box::new(left), Box::new(right), Fragment::internal("op"));
	match op {
		BoundOp::Equal => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		BoundOp::LessThan => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		BoundOp::LessThanEqual => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		BoundOp::GreaterThan => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		BoundOp::GreaterThanEqual => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
	}
}

fn and(left: Expression, right: Expression) -> Expression {
	Expression::And(AndExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("and"),
	})
}

fn or(left: Expression, right: Expression) -> Expression {
	Expression::Or(OrExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("or"),
	})
}

fn bound(column: &str, ty: ValueType, op: BoundOp, value: Value) -> ColumnBoundNode {
	ColumnBoundNode {
		column: column.to_string(),
		ty,
		op,
		value: ColumnBoundValue::Constant(value),
	}
}

#[test]
fn each_op_gives_a_bound_typed_as_the_column() {
	// A bound keeping the literal's own type would never compare with the column stats.
	for op in OPS {
		let condition = compare(op, column("block_number"), number("21000000"));
		assert_eq!(
			extract_column_bounds(&condition, &columns()),
			vec![bound("block_number", ValueType::Uint64, op, Value::Uint64(21_000_000))],
			"{op:?}"
		);
	}
}

#[test]
fn a_constant_on_the_left_reverses_the_op() {
	// 5 < x keeps rows above 5, so taking the op as written would prune the matching blocks.
	for op in OPS {
		let condition = compare(op, number("7"), column("block_number"));
		assert_eq!(
			extract_column_bounds(&condition, &columns()),
			vec![bound("block_number", ValueType::Uint64, op.reversed(), Value::Uint64(7))],
			"{op:?}"
		);
	}
}

#[test]
fn an_and_of_several_columns_gives_one_bound_per_conjunct() {
	// Every conjunct must hold for a row, so each one alone may prune.
	let condition = and(
		and(
			compare(BoundOp::GreaterThanEqual, column("block_time"), temporal("2026-01-01T00:00:00")),
			compare(BoundOp::LessThan, column("block_time"), temporal("2026-02-01T00:00:00")),
		),
		compare(BoundOp::GreaterThanEqual, column("block_number"), number("21000000")),
	);
	let at = |text: &str| -> DateTime { parse_datetime(Fragment::internal(text)).unwrap() };
	assert_eq!(
		extract_column_bounds(&condition, &columns()),
		vec![
			bound(
				"block_time",
				ValueType::DateTime,
				BoundOp::GreaterThanEqual,
				Value::DateTime(at("2026-01-01T00:00:00"))
			),
			bound(
				"block_time",
				ValueType::DateTime,
				BoundOp::LessThan,
				Value::DateTime(at("2026-02-01T00:00:00"))
			),
			bound("block_number", ValueType::Uint64, BoundOp::GreaterThanEqual, Value::Uint64(21_000_000)),
		]
	);
}

#[test]
fn an_or_gives_no_bound() {
	// Either side of an or may match alone, so neither side may prune.
	let condition = or(
		compare(BoundOp::GreaterThan, column("block_number"), number("10")),
		compare(BoundOp::LessThan, column("block_number"), number("5")),
	);
	assert!(extract_column_bounds(&condition, &columns()).is_empty());
}

#[test]
fn an_uncoercible_constant_gives_no_bound() {
	// A wrapped or rounded constant would prune blocks the filter still matches.
	let cases = [
		compare(BoundOp::GreaterThan, column("block_number"), number("-1")),
		compare(BoundOp::GreaterThan, column("block_number"), number("1.5")),
		compare(BoundOp::GreaterThan, column("block_time"), temporal("2026-01-01")),
		compare(BoundOp::Equal, column("flag"), number("1")),
		compare(BoundOp::Equal, column("symbol"), number("1")),
	];
	for condition in cases {
		assert!(extract_column_bounds(&condition, &columns()).is_empty(), "{condition:?}");
	}
}

#[test]
fn column_against_column_and_unknown_columns_give_no_bound() {
	// Only a constant or a parameter fixes one side, and a column outside the series has no stats.
	let pairs = compare(BoundOp::LessThan, column("block_number"), column("price"));
	assert!(extract_column_bounds(&pairs, &columns()).is_empty());
	let unknown = compare(BoundOp::LessThan, column("missing"), number("3"));
	assert!(extract_column_bounds(&unknown, &columns()).is_empty());
}

#[test]
fn a_parameter_becomes_a_variable_bound() {
	// A parameter is resolved per run, so the plan must carry its name and the column type.
	let condition = compare(
		BoundOp::GreaterThan,
		column("price"),
		Expression::Parameter(ParameterExpression::Named {
			fragment: Fragment::internal("$p"),
		}),
	);
	assert_eq!(
		extract_column_bounds(&condition, &columns()),
		vec![ColumnBoundNode {
			column: "price".to_string(),
			ty: ValueType::Float64,
			op: BoundOp::GreaterThan,
			value: ColumnBoundValue::Variable(VariableExpression {
				fragment: Fragment::internal("$p"),
			}),
		}]
	);
}
