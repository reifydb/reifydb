// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::series::{Series, SeriesKey};
use reifydb_rql_expression::{
	Expression,
	constant::ConstantExpression,
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_plan::nodes::SeriesBound;
use reifydb_value::value::Value;

use crate::plan::logical::whole_number;

#[derive(Debug, Clone, Default)]
pub struct SeriesPredicate {
	pub key_start: Option<u64>,
	pub key_end: Option<u64>,
	pub variant_tag: Option<u8>,

	pub remaining: Vec<Expression>,
}

impl SeriesPredicate {
	pub fn has_pushdown(&self) -> bool {
		self.key_start.is_some() || self.key_end.is_some() || self.variant_tag.is_some()
	}
}

pub fn extract_series_predicate(condition: &Expression, series: &Series) -> Option<SeriesPredicate> {
	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);

	let mut result = SeriesPredicate::default();

	for expr in conjuncts {
		if !try_extract_one(expr, &mut result, &series.key, series.tag.is_some()) {
			result.remaining.push(expr.clone());
		}
	}

	if result.has_pushdown() {
		Some(result)
	} else {
		None
	}
}

pub fn extract_series_bounds(condition: &Expression, key: &SeriesKey) -> (Vec<SeriesBound>, Vec<SeriesBound>) {
	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);

	let mut starts = Vec::new();
	let mut ends = Vec::new();
	for expr in conjuncts {
		match expr {
			Expression::GreaterThan(e) => push_bound(&e.left, &e.right, key, &mut starts, &mut ends),
			Expression::GreaterThanEqual(e) => push_bound(&e.left, &e.right, key, &mut starts, &mut ends),
			Expression::LessThan(e) => push_bound(&e.left, &e.right, key, &mut ends, &mut starts),
			Expression::LessThanEqual(e) => push_bound(&e.left, &e.right, key, &mut ends, &mut starts),
			Expression::Between(between) if is_key_column(&between.value, key.column()) => {
				if let Some(lower) = series_bound(&between.lower, key) {
					starts.push(lower);
				}
				if let Some(upper) = series_bound(&between.upper, key) {
					ends.push(upper);
				}
			}
			_ => {}
		}
	}
	(starts, ends)
}

fn push_bound(
	left: &Expression,
	right: &Expression,
	key: &SeriesKey,
	key_on_left: &mut Vec<SeriesBound>,
	key_on_right: &mut Vec<SeriesBound>,
) {
	if is_key_column(left, key.column())
		&& let Some(bound) = series_bound(right, key)
	{
		key_on_left.push(bound);
	} else if is_key_column(right, key.column())
		&& let Some(bound) = series_bound(left, key)
	{
		key_on_right.push(bound);
	}
}

fn series_bound(expr: &Expression, key: &SeriesKey) -> Option<SeriesBound> {
	match expr {
		Expression::Variable(variable) => Some(SeriesBound::Variable(variable.clone())),
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => Some(SeriesBound::Variable(VariableExpression {
			fragment: fragment.clone(),
		})),
		_ => constant_value(expr)
			.filter(|value| key.accepts(value))
			.and_then(|value| key.key_to_u64(value))
			.map(SeriesBound::Constant),
	}
}

pub(crate) fn flatten_and<'a>(expr: &'a Expression, out: &mut Vec<&'a Expression>) {
	match expr {
		Expression::And(and) => {
			flatten_and(&and.left, out);
			flatten_and(&and.right, out);
		}
		other => out.push(other),
	}
}

fn try_extract_one(expr: &Expression, result: &mut SeriesPredicate, key: &SeriesKey, has_tag: bool) -> bool {
	match expr {
		Expression::GreaterThanEqual(gte) => {
			if let Some(start) =
				key_operand(&gte.left, &gte.right, key).and_then(|value| key.first_key_from(value))
			{
				result.key_start = Some(merge_max(result.key_start, start));
				return true;
			}

			if let Some(end) =
				key_operand(&gte.right, &gte.left, key).and_then(|value| key.first_key_after(value))
			{
				result.key_end = Some(merge_min(result.key_end, end));
				return true;
			}
			false
		}

		Expression::GreaterThan(gt) => {
			if let Some(start) =
				key_operand(&gt.left, &gt.right, key).and_then(|value| key.first_key_after(value))
			{
				result.key_start = Some(merge_max(result.key_start, start));
				return true;
			}

			if let Some(end) =
				key_operand(&gt.right, &gt.left, key).and_then(|value| key.first_key_from(value))
			{
				result.key_end = Some(merge_min(result.key_end, end));
				return true;
			}
			false
		}

		Expression::LessThanEqual(lte) => {
			if let Some(end) =
				key_operand(&lte.left, &lte.right, key).and_then(|value| key.first_key_after(value))
			{
				result.key_end = Some(merge_min(result.key_end, end));
				return true;
			}

			if let Some(start) =
				key_operand(&lte.right, &lte.left, key).and_then(|value| key.first_key_from(value))
			{
				result.key_start = Some(merge_max(result.key_start, start));
				return true;
			}
			false
		}

		Expression::LessThan(lt) => {
			if let Some(end) =
				key_operand(&lt.left, &lt.right, key).and_then(|value| key.first_key_from(value))
			{
				result.key_end = Some(merge_min(result.key_end, end));
				return true;
			}

			if let Some(start) =
				key_operand(&lt.right, &lt.left, key).and_then(|value| key.first_key_after(value))
			{
				result.key_start = Some(merge_max(result.key_start, start));
				return true;
			}
			false
		}

		Expression::Between(between) => {
			if is_key_column(&between.value, key.column())
				&& let Some(start) =
					constant_value(&between.lower).and_then(|value| key.first_key_from(value))
				&& let Some(end) =
					constant_value(&between.upper).and_then(|value| key.first_key_after(value))
			{
				result.key_start = Some(merge_max(result.key_start, start));
				result.key_end = Some(merge_min(result.key_end, end));
				return true;
			}
			false
		}

		Expression::Equal(eq) if has_tag => {
			let Some(val) = try_tag_eq(&eq.left, &eq.right).or_else(|| try_tag_eq(&eq.right, &eq.left))
			else {
				return false;
			};
			if result.variant_tag.is_some_and(|tag| tag != val) {
				return false;
			}
			result.variant_tag = Some(val);
			true
		}
		_ => false,
	}
}

fn key_operand(maybe_col: &Expression, maybe_val: &Expression, key: &SeriesKey) -> Option<Value> {
	if !is_key_column(maybe_col, key.column()) {
		return None;
	}
	constant_value(maybe_val)
}

fn try_tag_eq(maybe_col: &Expression, maybe_val: &Expression) -> Option<u8> {
	if !is_tag_column(maybe_col) {
		return None;
	}
	extract_constant_u8(maybe_val)
}

fn is_key_column(expr: &Expression, key_column_name: &str) -> bool {
	match expr {
		Expression::Column(ColumnExpression(col_id)) => col_id.name.text() == key_column_name,
		Expression::AccessSource(access) => access.column.name.text() == key_column_name,
		_ => false,
	}
}

fn is_tag_column(expr: &Expression) -> bool {
	match expr {
		Expression::Column(ColumnExpression(col_id)) => col_id.name.text() == "tag",
		Expression::AccessSource(access) => access.column.name.text() == "tag",
		_ => false,
	}
}

fn constant_value(expr: &Expression) -> Option<Value> {
	match expr {
		Expression::Constant(constant) => constant.to_value().ok(),
		_ => None,
	}
}

fn extract_constant_u8(expr: &Expression) -> Option<u8> {
	match expr {
		Expression::Constant(ConstantExpression::Number {
			fragment,
		}) => whole_number(fragment),
		_ => None,
	}
}

fn merge_max(current: Option<u64>, new: u64) -> u64 {
	match current {
		Some(existing) => existing.max(new),
		None => new,
	}
}

fn merge_min(current: Option<u64>, new: u64) -> u64 {
	match current {
		Some(existing) => existing.min(new),
		None => new,
	}
}
