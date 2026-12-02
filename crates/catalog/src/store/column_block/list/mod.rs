// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::{buffer::SeriesId, object::TableId},
	},
	key::column::ColumnBlockKey,
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	CatalogStore,
	store::column_block::find::{
		collect_series_block_ids, collect_series_partition_block_ids, collect_table_block_ids,
		decode_column_block,
	},
};

impl CatalogStore {
	pub(crate) fn list_column_blocks(rx: &mut Transaction<'_>) -> Result<Vec<ColumnBlock>, ValueError> {
		let mut out = Vec::new();
		let mut stream = rx.range(ColumnBlockKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream.by_ref() {
			let multi = entry?;
			out.push(decode_column_block(EncodedCatalogRow::view(&multi.bytes)));
		}
		drop(stream);
		Ok(out)
	}

	pub(crate) fn list_column_blocks_for_series(
		rx: &mut Transaction<'_>,
		series_id: SeriesId,
	) -> Result<Vec<ColumnBlock>, ValueError> {
		let ids = collect_series_block_ids(rx, series_id)?;
		let mut out = Vec::with_capacity(ids.len());
		for id in ids {
			if let Some(block) = Self::find_column_block(rx, id)? {
				out.push(block);
			}
		}

		out.sort_by_key(|s| match s.source {
			ColumnBlockSource::Series {
				start,
				..
			} => start,
			_ => 0,
		});
		Ok(out)
	}

	pub(crate) fn list_column_blocks_for_series_partition(
		rx: &mut Transaction<'_>,
		series_id: SeriesId,
		partition: Partition,
	) -> Result<Vec<ColumnBlock>, ValueError> {
		let ids = collect_series_partition_block_ids(rx, series_id, partition)?;
		let mut out = Vec::with_capacity(ids.len());
		for id in ids {
			if let Some(block) = Self::find_column_block(rx, id)? {
				out.push(block);
			}
		}

		out.sort_by_key(|s| match s.source {
			ColumnBlockSource::Series {
				start,
				..
			} => start,
			_ => 0,
		});
		Ok(out)
	}

	pub(crate) fn list_column_blocks_for_table(
		rx: &mut Transaction<'_>,
		table_id: TableId,
	) -> Result<Vec<ColumnBlock>, ValueError> {
		let ids = collect_table_block_ids(rx, table_id)?;
		let mut out = Vec::with_capacity(ids.len());
		for id in ids {
			if let Some(block) = Self::find_column_block(rx, id)? {
				out.push(block);
			}
		}

		out.sort_by_key(|s| s.read_version());
		Ok(out)
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
pub mod tests;
