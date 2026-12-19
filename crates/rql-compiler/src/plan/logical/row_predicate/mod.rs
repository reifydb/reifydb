// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	binary::{BetweenExpression, EqExpression, InExpression},
	compound::TupleExpression,
	constant::ConstantExpression,
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_plan::nodes::{RowKey, RowKeyPredicate};
use reifydb_value::value::{number::parse::parse_primitive_uint, row_number::ROW_NUMBER_COLUMN_NAME};

#[derive(Debug, Clone, PartialEq)]
pub enum RowPredicate {
	Point(u64),

	List(Vec<u64>),

	Range {
		start: u64,
		end: u64,
	},
}

pub fn extract_row_predicate(expr: &Expression) -> Option<RowPredicate> {
	match expr {
		Expression::Equal(eq) => extract_from_equal(eq),

		Expression::In(in_expr) => extract_from_in(in_expr),

		Expression::Between(between) => extract_from_between(between),
		_ => None,
	}
}

fn extract_from_equal(eq: &EqExpression) -> Option<RowPredicate> {
	if let Some(value) = try_extract_rownum_eq(&eq.left, &eq.right) {
		return Some(RowPredicate::Point(value));
	}
	if let Some(value) = try_extract_rownum_eq(&eq.right, &eq.left) {
		return Some(RowPredicate::Point(value));
	}
	None
}

fn try_extract_rownum_eq(maybe_rownum: &Expression, maybe_value: &Expression) -> Option<u64> {
	if !is_rownum_column(maybe_rownum) {
		return None;
	}
	extract_constant_u64(maybe_value)
}

fn extract_from_in(in_expr: &InExpression) -> Option<RowPredicate> {
	if in_expr.negated || !is_rownum_column(&in_expr.value) {
		return None;
	}

	match in_expr.list.as_ref() {
		Expression::Tuple(tuple) => extract_list_from_tuple(tuple),
		Expression::List(list) => extract_list_from_expressions(&list.expressions),
		_ => None,
	}
}

fn extract_list_from_tuple(tuple: &TupleExpression) -> Option<RowPredicate> {
	extract_list_from_expressions(&tuple.expressions)
}

fn extract_list_from_expressions(expressions: &[Expression]) -> Option<RowPredicate> {
	let mut values = Vec::with_capacity(expressions.len());
	for expr in expressions {
		match extract_constant_u64(expr) {
			Some(v) => values.push(v),
			None => return None,
		}
	}
	if values.is_empty() {
		return None;
	}
	Some(RowPredicate::List(values))
}

fn extract_from_between(between: &BetweenExpression) -> Option<RowPredicate> {
	if !is_rownum_column(&between.value) {
		return None;
	}

	let start = extract_constant_u64(&between.lower)?;
	let end = extract_constant_u64(&between.upper)?;

	if start > end {
		return None;
	}

	Some(RowPredicate::Range {
		start,
		end,
	})
}

fn is_rownum_column(expr: &Expression) -> bool {
	match expr {
		Expression::Column(ColumnExpression(col_id)) => col_id.name.text() == ROW_NUMBER_COLUMN_NAME,
		Expression::AccessSource(access) => access.column.name.text() == ROW_NUMBER_COLUMN_NAME,
		_ => false,
	}
}

fn extract_constant_u64(expr: &Expression) -> Option<u64> {
	match expr {
		Expression::Constant(ConstantExpression::Number {
			fragment,
		}) => parse_primitive_uint::<u64>(fragment.clone()).ok(),
		_ => None,
	}
}

pub fn extract_row_key_predicate(expr: &Expression) -> Option<RowKeyPredicate> {
	let predicate = match expr {
		Expression::Equal(eq) => key_from_equal(eq).map(RowKeyPredicate::Point),
		Expression::In(in_expr) => keys_from_in(in_expr),
		Expression::Between(between) => keys_from_between(between),
		_ => None,
	}?;
	has_parameter(&predicate).then_some(predicate)
}

fn key_from_equal(eq: &EqExpression) -> Option<RowKey> {
	if is_rownum_column(&eq.left) {
		return extract_row_key(&eq.right);
	}
	if is_rownum_column(&eq.right) {
		return extract_row_key(&eq.left);
	}
	None
}

fn keys_from_in(in_expr: &InExpression) -> Option<RowKeyPredicate> {
	if in_expr.negated || !is_rownum_column(&in_expr.value) {
		return None;
	}
	let expressions = match in_expr.list.as_ref() {
		Expression::Tuple(tuple) => &tuple.expressions,
		Expression::List(list) => &list.expressions,
		_ => return None,
	};
	if expressions.is_empty() {
		return None;
	}
	let keys = expressions.iter().map(extract_row_key).collect::<Option<Vec<_>>>()?;
	Some(RowKeyPredicate::List(keys))
}

fn keys_from_between(between: &BetweenExpression) -> Option<RowKeyPredicate> {
	if !is_rownum_column(&between.value) {
		return None;
	}
	Some(RowKeyPredicate::Range {
		start: extract_row_key(&between.lower)?,
		end: extract_row_key(&between.upper)?,
	})
}

fn extract_row_key(expr: &Expression) -> Option<RowKey> {
	match expr {
		Expression::Variable(variable) => Some(RowKey::Variable(variable.clone())),
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => Some(RowKey::Variable(VariableExpression {
			fragment: fragment.clone(),
		})),
		_ => extract_constant_u64(expr).map(RowKey::Constant),
	}
}

fn has_parameter(predicate: &RowKeyPredicate) -> bool {
	match predicate {
		RowKeyPredicate::Point(key) => matches!(key, RowKey::Variable(_)),
		RowKeyPredicate::List(keys) => keys.iter().any(|key| matches!(key, RowKey::Variable(_))),
		RowKeyPredicate::Range {
			start,
			end,
		} => matches!(start, RowKey::Variable(_)) || matches!(end, RowKey::Variable(_)),
	}
}

#[cfg(test)]
pub mod tests;
