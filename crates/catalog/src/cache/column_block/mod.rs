// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::{buffer::SeriesId, column::ColumnBlockId, object::TableId},
	},
};
use reifydb_value::value::partition::Partition;

use crate::cache::{CatalogCache, MultiVersionColumnBlock};

impl CatalogCache {
	pub fn find_column_block_at(&self, id: ColumnBlockId, version: CommitVersion) -> Option<ColumnBlock> {
		self.column_blocks.get(&id).and_then(|entry| entry.value().get(version))
	}

	pub fn find_column_block(&self, id: ColumnBlockId) -> Option<ColumnBlock> {
		self.column_blocks.get(&id).and_then(|entry| entry.value().get_latest())
	}

	pub fn find_latest_column_block_for_table_at(
		&self,
		table_id: TableId,
		version: CommitVersion,
	) -> Option<ColumnBlock> {
		let entry = self.column_blocks_for_table.get(&table_id)?;
		let map = entry.value();

		for (_cv, block_id) in map.iter().rev() {
			if let Some(block) = self.find_column_block_at(*block_id, version) {
				return Some(block);
			}
		}
		None
	}

	pub fn list_column_blocks_for_series_at(
		&self,
		series_id: SeriesId,
		version: CommitVersion,
	) -> Vec<ColumnBlock> {
		let Some(entry) = self.column_blocks_for_series.get(&series_id) else {
			return Vec::new();
		};
		let buckets = entry.value();
		let mut out = Vec::with_capacity(buckets.len());
		for (_bs, _p, block_id) in buckets.iter() {
			if let Some(block) = self.find_column_block_at(*block_id, version) {
				out.push(block);
			}
		}
		out
	}

	pub fn list_column_blocks_for_series_partition_at(
		&self,
		series_id: SeriesId,
		partition: Partition,
		version: CommitVersion,
	) -> Vec<ColumnBlock> {
		let Some(entry) = self.column_blocks_for_series.get(&series_id) else {
			return Vec::new();
		};
		let buckets = entry.value();
		let mut out = Vec::new();
		for (_bs, p, block_id) in buckets.iter() {
			if p.unwrap_or_default() == partition
				&& let Some(block) = self.find_column_block_at(*block_id, version)
			{
				out.push(block);
			}
		}
		out
	}

	pub fn list_column_blocks_for_table_at(&self, table_id: TableId, version: CommitVersion) -> Vec<ColumnBlock> {
		let Some(entry) = self.column_blocks_for_table.get(&table_id) else {
			return Vec::new();
		};
		let map = entry.value();
		let mut out = Vec::with_capacity(map.len());
		for (_cv, block_id) in map.iter() {
			if let Some(block) = self.find_column_block_at(*block_id, version) {
				out.push(block);
			}
		}
		out
	}

	pub fn set_column_block(&self, id: ColumnBlockId, version: CommitVersion, block: Option<ColumnBlock>) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.column_blocks.get(&id)
			&& let Some(prev) = entry.value().get_latest()
		{
			self.remove_secondary_index_entry(&prev);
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
		match &block.source {
			ColumnBlockSource::Series {
				series_id,
				start,
				partition,
				..
			} => {
				let mut existing = self
					.column_blocks_for_series
					.get(series_id)
					.map(|e| e.value().clone())
					.unwrap_or_default();
				existing.insert((*start, *partition, block.id));
				self.column_blocks_for_series.insert(*series_id, existing);
			}
			ColumnBlockSource::Table {
				table_id,
				commit_version,
			} => {
				let mut existing = self
					.column_blocks_for_table
					.get(table_id)
					.map(|e| e.value().clone())
					.unwrap_or_default();
				existing.insert(*commit_version, block.id);
				self.column_blocks_for_table.insert(*table_id, existing);
			}
		}
	}

	fn remove_secondary_index_entry(&self, block: &ColumnBlock) {
		match &block.source {
			ColumnBlockSource::Series {
				series_id,
				start,
				partition,
				..
			} => {
				if let Some(entry) = self.column_blocks_for_series.get(series_id) {
					let mut updated = entry.value().clone();
					updated.remove(&(*start, *partition, block.id));
					if updated.is_empty() {
						self.column_blocks_for_series.remove(series_id);
					} else {
						self.column_blocks_for_series.insert(*series_id, updated);
					}
				}
			}
			ColumnBlockSource::Table {
				table_id,
				commit_version,
			} => {
				if let Some(entry) = self.column_blocks_for_table.get(table_id) {
					let mut updated = entry.value().clone();
					updated.remove(commit_version);
					if updated.is_empty() {
						self.column_blocks_for_table.remove(table_id);
					} else {
						self.column_blocks_for_table.insert(*table_id, updated);
					}
				}
			}
		}
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
