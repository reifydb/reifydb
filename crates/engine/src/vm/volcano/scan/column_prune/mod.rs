// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::column_block::{ColumnBlock, ColumnBlockSource};

pub(crate) fn prune_series_blocks(
	blocks: Vec<ColumnBlock>,
	key_range_start: Option<u64>,
	key_range_end: Option<u64>,
) -> Vec<ColumnBlock> {
	blocks.into_iter().filter(|block| overlaps_key_range(block, key_range_start, key_range_end)).collect()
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

#[cfg(test)]
mod tests;
