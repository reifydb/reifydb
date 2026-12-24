// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_model::{
	interface::catalog::{column::Column, partition::PartitionColumn},
	partition::PartitionError,
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::PartitionKey;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use super::{
	constant_type, eq_key_for, extract_partition_keys, flatten_and, in_key_for, is_column, keyed_by_id,
	literal_fragment, partition_value, through_dictionary, variable_of,
};

#[derive(Clone, Copy)]
enum Side {
	Lower,
	Upper,
}

impl Side {
	fn flipped(self) -> Side {
		match self {
			Side::Lower => Side::Upper,
			Side::Upper => Side::Lower,
		}
	}
}

type ValueBound = (Side, Bound<Box<PartitionKey>>);

pub fn scan_partition_keys(
	condition: &Expression,
	columns: &[Column],
	partition_by: &[PartitionColumn],
) -> Result<Option<Vec<PartitionKey>>, ValueError> {
	if partition_by.is_empty() {
		return Ok(None);
	}
	refuse_range_on_dictionary_id(condition, columns, partition_by)?;
	Ok(extract_partition_keys(condition, columns, partition_by)
		.or_else(|| extract_partition_prefix(condition, columns, partition_by).map(|prefix| vec![prefix])))
}

fn extract_partition_prefix(
	condition: &Expression,
	columns: &[Column],
	partition_by: &[PartitionColumn],
) -> Option<PartitionKey> {
	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);

	let mut keys = Vec::with_capacity(partition_by.len());
	for declared in partition_by {
		let col = columns.iter().find(|c| c.name == declared.name)?;
		let value_type = constant_type(col, declared);
		if let Some(key) = leading_key(&conjuncts, &declared.name, &value_type) {
			keys.push(through_dictionary(col, declared, key));
			continue;
		}
		if !keyed_by_id(col, declared)
			&& let Some(range) = range_key(&conjuncts, &declared.name, &value_type)
		{
			keys.push(range);
		}
		break;
	}

	let exact = keys.len() == partition_by.len() && keys.iter().all(is_exact);
	(!keys.is_empty() && !exact).then_some(PartitionKey::Prefix(keys))
}

fn leading_key(conjuncts: &[&Expression], col_name: &str, value_type: &ValueType) -> Option<PartitionKey> {
	conjuncts
		.iter()
		.find_map(|e| eq_key_for(e, col_name, value_type))
		.or_else(|| conjuncts.iter().find_map(|e| in_key_for(e, col_name, value_type)))
}

fn is_exact(key: &PartitionKey) -> bool {
	match key {
		PartitionKey::Constant(_)
		| PartitionKey::Variable {
			..
		} => true,
		PartitionKey::Dictionary {
			key,
			..
		} => is_exact(key),
		_ => false,
	}
}

fn range_key(conjuncts: &[&Expression], col_name: &str, value_type: &ValueType) -> Option<PartitionKey> {
	let mut start = Bound::Unbounded;
	let mut end = Bound::Unbounded;
	for (side, bound) in conjuncts.iter().flat_map(|e| value_bounds(e, col_name, value_type)) {
		let held = match side {
			Side::Lower => &mut start,
			Side::Upper => &mut end,
		};
		if matches!(held, Bound::Unbounded) {
			*held = bound;
		}
	}
	if matches!((&start, &end), (Bound::Unbounded, Bound::Unbounded)) {
		return None;
	}
	Some(PartitionKey::Range {
		start,
		end,
	})
}

fn value_bounds(expr: &Expression, col_name: &str, value_type: &ValueType) -> Vec<ValueBound> {
	match expr {
		Expression::GreaterThan(e) => compared(&e.left, &e.right, col_name, value_type, Side::Lower, false),
		Expression::GreaterThanEqual(e) => compared(&e.left, &e.right, col_name, value_type, Side::Lower, true),
		Expression::LessThan(e) => compared(&e.left, &e.right, col_name, value_type, Side::Upper, false),
		Expression::LessThanEqual(e) => compared(&e.left, &e.right, col_name, value_type, Side::Upper, true),
		Expression::Between(e) if is_column(&e.value, col_name) => {
			[(Side::Lower, bound_key(&e.lower, value_type)), (Side::Upper, bound_key(&e.upper, value_type))]
				.into_iter()
				.filter_map(|(side, key)| key.map(|key| (side, Bound::Included(Box::new(key)))))
				.collect()
		}
		_ => Vec::new(),
	}
}

fn compared(
	left: &Expression,
	right: &Expression,
	col_name: &str,
	value_type: &ValueType,
	side: Side,
	inclusive: bool,
) -> Vec<ValueBound> {
	let (other, side) = if is_column(left, col_name) {
		(right, side)
	} else if is_column(right, col_name) {
		(left, side.flipped())
	} else {
		return Vec::new();
	};
	let Some(key) = bound_key(other, value_type) else {
		return Vec::new();
	};
	let key = Box::new(key);
	let bound = if inclusive {
		Bound::Included(key)
	} else {
		Bound::Excluded(key)
	};
	vec![(side, bound)]
}

fn bound_key(expr: &Expression, value_type: &ValueType) -> Option<PartitionKey> {
	if let Some(variable) = variable_of(expr) {
		return Some(PartitionKey::Variable {
			variable,
			ty: value_type.clone(),
		});
	}
	let fragment = literal_fragment(expr, value_type)?;
	if value_type.is_integer() && !is_integer_literal(fragment.text()) {
		return None;
	}
	partition_value(value_type, fragment).map(PartitionKey::Constant)
}

fn is_integer_literal(text: &str) -> bool {
	let digits = text.trim().trim_start_matches(['-', '+']);
	!digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit() || c == '_')
}

fn refuse_range_on_dictionary_id(
	condition: &Expression,
	columns: &[Column],
	partition_by: &[PartitionColumn],
) -> Result<(), ValueError> {
	let mut conjuncts = Vec::new();
	flatten_and(condition, &mut conjuncts);
	for declared in partition_by {
		let Some(col) = columns.iter().find(|c| c.name == declared.name) else {
			continue;
		};
		if !keyed_by_id(col, declared) {
			continue;
		}
		if let Some(range) = conjuncts.iter().find(|e| ranges_over(e, &declared.name)) {
			return Err(PartitionError::RangeOnDictionaryId {
				column: declared.name.clone(),
				fragment: range.full_fragment_owned(),
			}
			.into());
		}
	}
	Ok(())
}

fn ranges_over(expr: &Expression, col_name: &str) -> bool {
	match expr {
		Expression::GreaterThan(e) => is_column(&e.left, col_name) || is_column(&e.right, col_name),
		Expression::GreaterThanEqual(e) => is_column(&e.left, col_name) || is_column(&e.right, col_name),
		Expression::LessThan(e) => is_column(&e.left, col_name) || is_column(&e.right, col_name),
		Expression::LessThanEqual(e) => is_column(&e.left, col_name) || is_column(&e.right, col_name),
		Expression::Between(e) => is_column(&e.value, col_name),
		_ => false,
	}
}

#[cfg(test)]
mod tests;
