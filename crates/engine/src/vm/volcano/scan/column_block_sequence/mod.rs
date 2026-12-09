// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{error::diagnostic::internal::internal, interface::catalog::column_block::ColumnBlock};
use reifydb_store_column::{block::BlockData, device::BlockFileKey, store::ColumnStore};
use reifydb_value::error::ValueError;

use crate::vm::volcano::scan::column_decode::BlockDecoder;

pub(crate) fn load_block(
	store: &ColumnStore,
	decoder: &BlockDecoder,
	block: &ColumnBlock,
) -> Result<BlockData, ValueError> {
	let data = store
		.open(&BlockFileKey::of(block))?
		.ok_or_else(|| {
			ValueError(Box::new(internal(format!("column block {} is missing from the column store", block.id))))
		})?
		.read(None)?;
	decoder.decode(data)
}

#[cfg(test)]
mod tests;
