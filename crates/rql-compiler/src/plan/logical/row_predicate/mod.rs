// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	binary::{BetweenExpression, EqExpression, InExpression},
	compound::TupleExpression,
	constant::ConstantExpression,
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_plan::nodes::RowKey;
use reifydb_value::value::{number::parse::parse_primitive_uint, row_number::ROW_NUMBER_COLUMN_NAME};

#[derive(Debug, Clone, PartialEq)]
pub enum RowPredicate {
	Keys(Vec<RowKey>),

	Range {
		start: RowKey,
		end: RowKey,
	},
}

pub fn extract_row_predicate(expr: &Expression) -> Option<RowPredicate> {
	match expr {
		Expression::Equal(eq) => key_from_equal(eq).map(|key| RowPredicate::Keys(vec![key])),
		Expression::In(in_expr) => keys_from_in(in_expr),
		Expression::Between(between) => keys_from_between(between),
		_ => None,
	}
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

fn keys_from_in(in_expr: &InExpression) -> Option<RowPredicate> {
	if in_expr.negated || !is_rownum_column(&in_expr.value) {
		return None;
	}
	let expressions = match in_expr.list.as_ref() {
		Expression::Tuple(TupleExpression {
			expressions,
			..
		}) => expressions,
		Expression::List(list) => &list.expressions,
		_ => return None,
	};
	if expressions.is_empty() {
		return None;
	}
	let keys = expressions.iter().map(extract_row_key).collect::<Option<Vec<_>>>()?;
	Some(RowPredicate::Keys(keys))
}

fn keys_from_between(between: &BetweenExpression) -> Option<RowPredicate> {
	if !is_rownum_column(&between.value) {
		return None;
	}
	let start = extract_row_key(&between.lower)?;
	let end = extract_row_key(&between.upper)?;
	if let (RowKey::Constant(start), RowKey::Constant(end)) = (&start, &end)
		&& start > end
	{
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

#[cfg(test)]
pub mod tests;
