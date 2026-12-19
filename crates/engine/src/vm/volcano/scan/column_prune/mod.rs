// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb_core::{
	interface::catalog::column_block::{ColumnBlock, ColumnBlockSource},
	value::stats::{ColumnBound, bound_value},
};
use reifydb_rql_compiler::nodes::{ColumnBoundNode, ColumnBoundValue};
use reifydb_rql_evaluate::stack::SymbolTable;

pub(crate) fn prune_series_blocks(
	blocks: Vec<ColumnBlock>,
	key_range_start: Option<u64>,
	key_range_end: Option<u64>,
) -> Vec<ColumnBlock> {
	blocks.into_iter().filter(|block| overlaps_key_range(block, key_range_start, key_range_end)).collect()
}

pub(crate) fn prune_by_bounds(blocks: Vec<ColumnBlock>, bounds: &[ColumnBound]) -> Vec<ColumnBlock> {
	blocks.into_iter().filter(|block| !is_excluded(block, bounds)).collect()
}

fn overlaps_key_range(block: &ColumnBlock, start: Option<u64>, end: Option<u64>) -> bool {
	let ColumnBlockSource::Series {
		start: block_start,
		end: block_end,
		..
	} = block.source;
	if start.is_some_and(|start| block_end <= start) {
		return false;
	}
	if end.is_some_and(|end| block_start >= end) {
		return false;
	}
	true
}

fn is_excluded(block: &ColumnBlock, bounds: &[ColumnBound]) -> bool {
	bounds.iter().any(|bound| block.find_stats(&bound.column).is_some_and(|range| bound.excludes(range)))
}

pub(crate) fn resolve_column_bounds(nodes: &[ColumnBoundNode], symbols: &SymbolTable) -> Vec<ColumnBound> {
	nodes.iter().filter_map(|node| resolve_column_bound(node, symbols)).collect()
}

fn resolve_column_bound(node: &ColumnBoundNode, symbols: &SymbolTable) -> Option<ColumnBound> {
	let value = match &node.value {
		ColumnBoundValue::Constant(value) => value.clone(),
		ColumnBoundValue::Variable(variable) => {
			let (value, _) = symbols.get(variable.name())?.as_scalar()?;
			bound_value(value.clone(), &node.ty)?
		}
	};
	Some(ColumnBound {
		column: node.column.clone(),
		op: node.op,
		value,
	})
}

pub(crate) fn intersect_rows(left: &[Range<usize>], right: &[Range<usize>]) -> Vec<Range<usize>> {
	let mut out: Vec<Range<usize>> = Vec::new();
	let (mut left_index, mut right_index) = (0, 0);
	while left_index < left.len() && right_index < right.len() {
		let (a, b) = (&left[left_index], &right[right_index]);
		let overlap = a.start.max(b.start)..a.end.min(b.end);
		if !overlap.is_empty() {
			push_coalesced(&mut out, overlap);
		}
		match a.end <= b.end {
			true => left_index += 1,
			false => right_index += 1,
		}
	}
	out
}

pub(crate) fn push_coalesced(rows: &mut Vec<Range<usize>>, next: Range<usize>) {
	match rows.last_mut() {
		Some(last) if last.end == next.start => last.end = next.end,
		_ => rows.push(next),
	}
}

#[cfg(test)]
mod tests;
