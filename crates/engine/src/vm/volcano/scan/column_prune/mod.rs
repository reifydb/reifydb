// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::discriminant;

use reifydb_core::interface::catalog::column_block::{ColumnBlock, ColumnBlockSource};
use reifydb_store_column::predicate::{ColRef, Predicate};
use reifydb_value::value::Value;

pub(crate) fn prune_series_blocks(
	blocks: Vec<ColumnBlock>,
	key_range_start: Option<u64>,
	key_range_end: Option<u64>,
	predicate: Option<&Predicate>,
) -> Vec<ColumnBlock> {
	blocks.into_iter()
		.filter(|block| overlaps_key_range(block, key_range_start, key_range_end))
		.filter(|block| predicate.is_none_or(|predicate| stats_admit(block, predicate)))
		.collect()
}

fn overlaps_key_range(block: &ColumnBlock, start: Option<u64>, end: Option<u64>) -> bool {
	let ColumnBlockSource::Series {
		start: block_start,
		end: block_end,
		..
	} = block.source
	else {
		return true;
	};
	if start.is_some_and(|start| block_end <= start) {
		return false;
	}
	if end.is_some_and(|end| block_start >= end) {
		return false;
	}
	true
}

fn stats_admit(block: &ColumnBlock, predicate: &Predicate) -> bool {
	match predicate {
		Predicate::Eq(column, value) => match bounds(block, column, value) {
			Some((min, max)) => value >= min && value <= max,
			None => true,
		},
		Predicate::Lt(column, value) => match bounds(block, column, value) {
			Some((min, _)) => min < value,
			None => true,
		},
		Predicate::LtEq(column, value) => match bounds(block, column, value) {
			Some((min, _)) => min <= value,
			None => true,
		},
		Predicate::Gt(column, value) => match bounds(block, column, value) {
			Some((_, max)) => max > value,
			None => true,
		},
		Predicate::GtEq(column, value) => match bounds(block, column, value) {
			Some((_, max)) => max >= value,
			None => true,
		},
		Predicate::And(clauses) => clauses.iter().all(|clause| stats_admit(block, clause)),
		Predicate::Or(clauses) => clauses.is_empty() || clauses.iter().any(|clause| stats_admit(block, clause)),
		_ => true,
	}
}

fn bounds<'a>(block: &'a ColumnBlock, column: &ColRef, probe: &Value) -> Option<(&'a Value, &'a Value)> {
	let stats = block.stats.iter().find(|stats| stats.column == column.0)?;
	let min = stats.min.as_ref()?;
	let max = stats.max.as_ref()?;
	if !comparable(min, probe) || !comparable(max, probe) {
		return None;
	}
	Some((min, max))
}

fn comparable(bound: &Value, probe: &Value) -> bool {
	if matches!(bound, Value::None { .. } | Value::Any(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_)) {
		return false;
	}
	discriminant(bound) == discriminant(probe)
}

#[cfg(test)]
mod tests;
