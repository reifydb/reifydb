// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockKind, ColumnBlockSource},
		id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
	},
	key::column::{ColumnBlockKey, SeriesColumnBlockKey},
	return_internal_error,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	CatalogStore,
	store::{
		column_block::shape::{column_block, deserialize_column_stats, deserialize_partition_values},
		durability::read_durability,
	},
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
		decode_column_block(EncodedCatalogRow::view(&multi.bytes)).map(Some)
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
	let mut stream =
		rx.range(SeriesColumnBlockKey::partition_scan(series_id, &partition), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		let multi = entry?;
		ids.push(ColumnBlockId(decode_block_link(EncodedPodRow::view(&multi.bytes))?));
	}
	drop(stream);
	Ok(ids)
}

pub(crate) fn decode_column_block(bytes: &EncodedCatalogRow) -> Result<ColumnBlock, ValueError> {
	let id = ColumnBlockId(column_block::get_id(bytes));
	let namespace = NamespaceId(column_block::get_namespace(bytes));
	let kind_byte = column_block::get_kind(bytes);
	let kind = ColumnBlockKind::try_from(kind_byte).expect("invalid stored ColumnBlockKind");
	let source_id = column_block::get_source_id(bytes);
	let start = column_block::get_start(bytes);
	let end = column_block::get_end(bytes);
	let row_count = column_block::get_row_count(bytes);
	let stored = column_block::get_partition(bytes);
	let partition = (!stored.as_bytes().is_empty()).then(|| Partition::from_encoded(stored.as_bytes()));

	let source = match kind {
		ColumnBlockKind::Series => ColumnBlockSource::Series {
			series_id: SeriesId::new(
				source_id,
				read_durability(
					column_block::get_source_durability(bytes),
					format_args!("source of column block {}", id.0),
				)?,
			),
			partition,
			start,
			end,
		},
	};

	Ok(ColumnBlock {
		id,
		namespace,
		source,
		row_count,
		partition_values: deserialize_partition_values(&column_block::get_partition_values(bytes)),
		newest_time: column_block::get_newest_time(bytes),
		stats: deserialize_column_stats(&column_block::get_stats(bytes))?,
	})
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
pub mod tests;
