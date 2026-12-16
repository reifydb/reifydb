// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		Expression,
		constant::ConstantExpression,
		reference::{ColumnExpression, ParameterExpression, VariableExpression},
	},
	interface::catalog::column::Column,
	value::stats::{BoundOp, ValueRange, bound_value},
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		temporal::parse::{
			date::parse_date, datetime::parse_datetime, duration::parse_duration, time::parse_time,
		},
	},
};

use crate::{
	nodes::{ColumnBoundNode, ColumnBoundValue},
	plan::logical::series_predicate::flatten_and,
};

pub fn extract_column_bounds(condition: &Expression, columns: &[Column]) -> Vec<ColumnBoundNode> {
	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);
	conjuncts.into_iter().filter_map(|conjunct| bound_of(conjunct, columns)).collect()
}

fn bound_of(conjunct: &Expression, columns: &[Column]) -> Option<ColumnBoundNode> {
	let (op, left, right) = match conjunct {
		Expression::Equal(equal) => (BoundOp::Equal, &equal.left, &equal.right),
		Expression::LessThan(less) => (BoundOp::LessThan, &less.left, &less.right),
		Expression::LessThanEqual(less) => (BoundOp::LessThanEqual, &less.left, &less.right),
		Expression::GreaterThan(greater) => (BoundOp::GreaterThan, &greater.left, &greater.right),
		Expression::GreaterThanEqual(greater) => (BoundOp::GreaterThanEqual, &greater.left, &greater.right),
		_ => return None,
	};
	if let Some(column) = bounded_column(left, columns) {
		return build_bound(column, op, right);
	}
	let column = bounded_column(right, columns)?;
	build_bound(column, op.reversed(), left)
}

fn bounded_column<'a>(expression: &Expression, columns: &'a [Column]) -> Option<&'a Column> {
	let name = match expression {
		Expression::Column(ColumnExpression(column)) => column.name.text(),
		Expression::AccessSource(access) => access.column.name.text(),
		_ => return None,
	};
	columns.iter()
		.find(|column| column.name == name)
		.filter(|column| column.dictionary_id.is_none() && ValueRange::accepts(&column.constraint.get_type()))
}

fn build_bound(column: &Column, op: BoundOp, operand: &Expression) -> Option<ColumnBoundNode> {
	let ty = column.constraint.get_type();
	let value = match operand {
		Expression::Constant(constant) => {
			ColumnBoundValue::Constant(bound_value(constant_value(constant)?, &ty)?)
		}
		Expression::Variable(variable) => ColumnBoundValue::Variable(variable.clone()),
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => ColumnBoundValue::Variable(VariableExpression {
			fragment: fragment.clone(),
		}),
		_ => return None,
	};
	Some(ColumnBoundNode {
		column: column.name.clone(),
		ty,
		op,
		value,
	})
}

fn constant_value(constant: &ConstantExpression) -> Option<Value> {
	match constant {
		ConstantExpression::Temporal {
			fragment,
		} => temporal_value(fragment.clone()),
		ConstantExpression::Number {
			..
		}
		| ConstantExpression::Text {
			..
		} => constant.to_value().ok(),
		ConstantExpression::Duration {
			fragment,
		} => parse_duration(fragment.clone()).ok().map(Value::Duration),
		ConstantExpression::Bool {
			..
		}
		| ConstantExpression::None {
			..
		} => None,
	}
}

fn temporal_value(fragment: Fragment) -> Option<Value> {
	let text = fragment.text();
	if text.starts_with(['P', 'p']) {
		return parse_duration(fragment).ok().map(Value::Duration);
	}
	match (text.contains(':'), text.contains('-')) {
		(true, true) => parse_datetime(fragment).ok().map(Value::DateTime),
		(false, true) => parse_date(fragment).ok().map(Value::Date),
		(true, false) => parse_time(fragment).ok().map(Value::Time),
		(false, false) => None,
	}
}

#[cfg(test)]
mod tests;
