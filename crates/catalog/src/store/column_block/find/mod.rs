// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, pod::EncodedPodRow};
use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockKind, ColumnBlockSource},
		id::{
			buffer::SeriesId,
			column::ColumnBlockId,
			object::{NamespaceId, TableId},
		},
	},
	key::column::{ColumnBlockKey, SeriesColumnBlockKey, TableColumnBlockKey},
	return_internal_error,
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	CatalogStore,
	store::column_block::shape::{column_block, deserialize_partition_values, deserialize_stats},
};

fn decode_block_link(row: &EncodedPodRow) -> Result<u64, ValueError> {
	let Ok(bytes) = <[u8; 8]>::try_from(row.body()) else {
		return_internal_error!(
			"Column block link is {} bytes wide, expected 8. This indicates a corrupt link row.",
			row.len()
		)
	};
	Ok(u64::from_be_bytes(bytes))
}

impl CatalogStore {
	pub(crate) fn find_column_block(
		rx: &mut Transaction<'_>,
		id: ColumnBlockId,
	) -> Result<Option<ColumnBlock>, ValueError> {
		let Some(multi) = rx.get(&[ColumnBlockKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};
		Ok(Some(decode_column_block(EncodedCatalogRow::view(&multi.bytes))))
	}

	pub(crate) fn find_latest_column_block_for_table(
		rx: &mut Transaction<'_>,
		table_id: TableId,
	) -> Result<Option<ColumnBlock>, ValueError> {
		let mut latest: Option<ColumnBlock> = None;
		for id in collect_table_block_ids(rx, table_id)? {
			if let Some(block) = Self::find_column_block(rx, id)? {
				match &latest {
					Some(prev) if block.read_version() <= prev.read_version() => {}
					_ => latest = Some(block),
				}
			}
		}
		Ok(latest)
	}
}

pub(crate) fn collect_series_block_ids(
	rx: &mut Transaction<'_>,
	series_id: SeriesId,
) -> Result<Vec<ColumnBlockId>, ValueError> {
	let mut ids = Vec::new();
	let mut stream = rx.range(SeriesColumnBlockKey::full_scan(series_id), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		let multi = entry?;
		ids.push(ColumnBlockId(decode_block_link(EncodedPodRow::view(&multi.bytes))?));
	}
	drop(stream);
	Ok(ids)
}

pub(crate) fn collect_series_partition_block_ids(
	rx: &mut Transaction<'_>,
	series_id: SeriesId,
	partition: Partition,
) -> Result<Vec<ColumnBlockId>, ValueError> {
	let mut ids = Vec::new();
	let mut stream = rx.range(SeriesColumnBlockKey::partition_scan(series_id, partition), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		let multi = entry?;
		ids.push(ColumnBlockId(decode_block_link(EncodedPodRow::view(&multi.bytes))?));
	}
	drop(stream);
	Ok(ids)
}

pub(crate) fn collect_table_block_ids(
	rx: &mut Transaction<'_>,
	table_id: TableId,
) -> Result<Vec<ColumnBlockId>, ValueError> {
	let mut ids = Vec::new();
	let mut stream = rx.range(TableColumnBlockKey::full_scan(table_id), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		let multi = entry?;
		ids.push(ColumnBlockId(decode_block_link(EncodedPodRow::view(&multi.bytes))?));
	}
	drop(stream);
	Ok(ids)
}

pub(crate) fn decode_column_block(bytes: &EncodedCatalogRow) -> ColumnBlock {
	let id = ColumnBlockId(column_block::get_id(bytes));
	let namespace = NamespaceId(column_block::get_namespace(bytes));
	let kind_byte = column_block::get_kind(bytes);
	let kind = ColumnBlockKind::try_from(kind_byte).expect("invalid stored ColumnBlockKind");
	let source_id = column_block::get_source_id(bytes);
	let start = column_block::get_start(bytes);
	let end = column_block::get_end(bytes);
	let read_version = CommitVersion(column_block::get_read_version(bytes));
	let row_count = column_block::get_row_count(bytes);
	let partition = column_block::try_get_partition_hi(bytes)
		.zip(column_block::try_get_partition_lo(bytes))
		.map(|(hi, lo)| Partition(((hi as u128) << 64) | lo as u128));

	let source = match kind {
		ColumnBlockKind::Table => ColumnBlockSource::Table {
			table_id: TableId(source_id),
			commit_version: read_version,
		},
		ColumnBlockKind::Series => ColumnBlockSource::Series {
			series_id: SeriesId(source_id),
			partition,
			start,
			end,
		},
	};

	ColumnBlock {
		id,
		namespace,
		source,
		row_count,
		partition_values: deserialize_partition_values(&column_block::get_partition_values(bytes)),
		stats: deserialize_stats(&column_block::get_stats(bytes)),
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
pub mod tests;
