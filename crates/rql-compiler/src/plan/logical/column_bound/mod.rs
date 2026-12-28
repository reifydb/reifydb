// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::names::NameLookup;
use reifydb_model::{
	interface::catalog::column::Column,
	value::stats::{BoundOp, ValueRange, bound_value},
};
use reifydb_rql_expression::{
	Expression,
	constant::ConstantExpression,
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_plan::nodes::{ColumnBoundNode, ColumnBoundValue};
use reifydb_value::value::{
	Value,
	temporal::parse::{duration::parse_duration, parse_temporal},
};

use crate::plan::logical::series_predicate::flatten_and;

pub fn extract_column_bounds(condition: &Expression, columns: &[Column]) -> Vec<ColumnBoundNode> {
	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);
	let names = NameLookup::new(columns.iter().map(|column| column.name.as_str()));
	conjuncts
		.into_iter()
		.filter_map(|conjunct| bound_of(conjunct, |name| names.first(name).map(|index| &columns[index])))
		.collect()
}

fn bound_of<'a>(conjunct: &Expression, find: impl Fn(&str) -> Option<&'a Column>) -> Option<ColumnBoundNode> {
	let (op, left, right) = match conjunct {
		Expression::Equal(equal) => (BoundOp::Equal, &equal.left, &equal.right),
		Expression::LessThan(less) => (BoundOp::LessThan, &less.left, &less.right),
		Expression::LessThanEqual(less) => (BoundOp::LessThanEqual, &less.left, &less.right),
		Expression::GreaterThan(greater) => (BoundOp::GreaterThan, &greater.left, &greater.right),
		Expression::GreaterThanEqual(greater) => (BoundOp::GreaterThanEqual, &greater.left, &greater.right),
		_ => return None,
	};
	if let Some(column) = bounded_column(left, &find) {
		return build_bound(column, op, right);
	}
	let column = bounded_column(right, &find)?;
	build_bound(column, op.reversed(), left)
}

fn bounded_column<'a>(expression: &Expression, find: impl Fn(&str) -> Option<&'a Column>) -> Option<&'a Column> {
	let name = match expression {
		Expression::Column(ColumnExpression(column)) => column.name.text(),
		Expression::AccessSource(access) => access.column.name.text(),
		_ => return None,
	};
	find(name).filter(|column| column.dictionary_id.is_none() && ValueRange::accepts(&column.constraint.get_type()))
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
		} => parse_temporal(fragment.clone()).ok(),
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

#[cfg(test)]
mod tests;
