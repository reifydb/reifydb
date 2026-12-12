// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::{buffer::SeriesId, column::ColumnBlockId},
	},
};
use reifydb_value::value::partition::Partition;

use crate::cache::{CatalogCache, MultiVersionColumnBlock};

#[derive(Debug, Clone)]
pub(crate) struct SeriesBlocks {
	ids: BTreeSet<(u64, Option<Partition>, ColumnBlockId)>,
	removed_at: CommitVersion,
}

impl CatalogCache {
	pub fn find_column_block_at(&self, id: ColumnBlockId, version: CommitVersion) -> Option<ColumnBlock> {
		self.column_blocks.get(&id).and_then(|entry| entry.value().get(version))
	}

	pub fn find_column_block(&self, id: ColumnBlockId) -> Option<ColumnBlock> {
		self.column_blocks.get(&id).and_then(|entry| entry.value().get_latest())
	}

	pub fn list_column_blocks_for_series_at(
		&self,
		series_id: SeriesId,
		version: CommitVersion,
	) -> Option<Vec<ColumnBlock>> {
		let entry = self.column_blocks_for_series.get(&series_id)?;
		let blocks = entry.value();
		if version < blocks.removed_at {
			return None;
		}
		let mut out = Vec::with_capacity(blocks.ids.len());
		for (_bs, _p, block_id) in blocks.ids.iter() {
			if let Some(block) = self.find_column_block_at(*block_id, version) {
				out.push(block);
			}
		}
		Some(out)
	}

	pub fn list_column_blocks_for_series_partition_at(
		&self,
		series_id: SeriesId,
		partition: Partition,
		version: CommitVersion,
	) -> Option<Vec<ColumnBlock>> {
		let entry = self.column_blocks_for_series.get(&series_id)?;
		let blocks = entry.value();
		if version < blocks.removed_at {
			return None;
		}
		let mut out = Vec::new();
		for (_bs, p, block_id) in blocks.ids.iter() {
			if p.unwrap_or_default() == partition
				&& let Some(block) = self.find_column_block_at(*block_id, version)
			{
				out.push(block);
			}
		}
		Some(out)
	}

	pub fn set_column_block(&self, id: ColumnBlockId, version: CommitVersion, block: Option<ColumnBlock>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.column_blocks.get(&id)
			&& let Some(prev) = entry.value().get_latest()
		{
			self.remove_secondary_index_entry(&prev, version);
		}

		let multi = self.column_blocks.get_or_insert_with(id, MultiVersionColumnBlock::new);
		match block {
			Some(new) => {
				self.insert_secondary_index_entry(&new);
				multi.value().insert(version, new);
			}
			None => {
				multi.value().remove(version);
			}
		}
	}

	fn insert_secondary_index_entry(&self, block: &ColumnBlock) {
		let ColumnBlockSource::Series {
			series_id,
			start,
			partition,
			..
		} = &block.source;
		let mut existing = match self.column_blocks_for_series.get(series_id) {
			Some(entry) => entry.value().clone(),
			None => SeriesBlocks {
				ids: BTreeSet::new(),
				removed_at: CommitVersion(0),
			},
		};
		existing.ids.insert((*start, *partition, block.id));
		self.column_blocks_for_series.insert(*series_id, existing);
	}

	fn remove_secondary_index_entry(&self, block: &ColumnBlock, version: CommitVersion) {
		let ColumnBlockSource::Series {
			series_id,
			start,
			partition,
			..
		} = &block.source;
		if let Some(entry) = self.column_blocks_for_series.get(series_id) {
			let mut updated = entry.value().clone();
			updated.ids.remove(&(*start, *partition, block.id));
			updated.removed_at = updated.removed_at.max(version);
			self.column_blocks_for_series.insert(*series_id, updated);
		}
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
