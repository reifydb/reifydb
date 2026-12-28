// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod series_key;

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_model::{
	delta::SetPre,
	interface::catalog::{series::SeriesPartitionMetadata, storage::StorageId},
	internal_err,
	key::{
		any::TaggedKey,
		series::{SeriesRowKey, partitioned::PartitionedSeriesRowKey},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition},
};
use series_key::SeriesKey;

use crate::{
	txn::{FlowStorageTransaction, StorageTransaction},
	writer::Written,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesRowAddress {
	pub storage: StorageId,
	pub partition: Option<Partition>,
	pub variant_tag: Option<u8>,
	pub key: u64,
	pub sequence: u64,
}

impl SeriesRowAddress {
	pub fn encoded(self) -> EncodedKey {
		match self.partition {
			Some(partition) => PartitionedSeriesRowKey::encoded(
				self.storage,
				partition,
				self.variant_tag,
				self.key,
				self.sequence,
			),
			None => SeriesRowKey {
				storage: self.storage,
				variant_tag: self.variant_tag,
				key: self.key,
				sequence: self.sequence,
			}
			.encode(),
		}
	}

	pub fn tagged(self) -> TaggedKey {
		match self.partition {
			Some(partition) => PartitionedSeriesRowKey::new(
				self.storage,
				partition,
				self.variant_tag,
				self.key,
				self.sequence,
			)
			.into(),
			None => SeriesRowKey {
				storage: self.storage,
				variant_tag: self.variant_tag,
				key: self.key,
				sequence: self.sequence,
			}
			.into(),
		}
	}
}

pub struct SeriesWriter<'a, T: StorageTransaction> {
	txn: &'a mut T,
}

impl<'a, T: StorageTransaction> SeriesWriter<'a, T> {
	pub fn new(txn: &'a mut T) -> Self {
		Self {
			txn,
		}
	}

	pub fn append(&mut self, rows: Vec<(TaggedKey, EncodedBytes)>) -> Result<Written, ValueError> {
		self.set_tagged(rows.into_iter().map(|(key, row)| (key, row, SetPre::Unknown)).collect())
	}

	pub fn update(&mut self, rows: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<Written, ValueError> {
		self.set_tagged(rows)
	}

	pub fn delete(&mut self, rows: Vec<(TaggedKey, EncodedBytes)>) -> Result<Written, ValueError> {
		let replaced = rows.iter().map(|(_, pre)| pre.clone()).collect();
		self.txn.remove_with_pre(rows)?;
		Ok(Written {
			written: Vec::new(),
			replaced,
		})
	}

	fn set_tagged(&mut self, rows: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<Written, ValueError> {
		let written = rows.iter().map(|(_, row, _)| row.clone()).collect();
		self.txn.set_with_pre(rows)?;
		Ok(Written {
			written,
			replaced: Vec::new(),
		})
	}
}

pub struct FlowSeriesWriter<'a, T: FlowStorageTransaction> {
	txn: &'a mut T,
}

impl<'a, T: FlowStorageTransaction> FlowSeriesWriter<'a, T> {
	pub fn new(txn: &'a mut T) -> Self {
		Self {
			txn,
		}
	}

	pub fn append(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.txn.set(keys, rows)
	}

	pub fn update(
		&mut self,
		pre_keys: Vec<EncodedKey>,
		post_keys: Vec<EncodedKey>,
		rows: Vec<EncodedBytes>,
	) -> Result<(), ValueError> {
		if pre_keys.len() != post_keys.len() || post_keys.len() != rows.len() {
			return internal_err!(
				"series update got {} pre keys, {} post keys and {} rows",
				pre_keys.len(),
				post_keys.len(),
				rows.len()
			);
		}
		for ((pre_key, post_key), row) in pre_keys.into_iter().zip(post_keys).zip(rows) {
			if pre_key != post_key {
				self.txn.remove(vec![pre_key])?;
			}
			self.txn.set(vec![post_key], vec![row])?;
		}
		Ok(())
	}

	pub fn delete(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.txn.remove(keys)
	}
}

pub struct SeriesDeleteTally {
	pub count: u64,
	pub key_min: SeriesKey,
	pub key_max: SeriesKey,
}

impl SeriesDeleteTally {
	pub fn new() -> Self {
		Self {
			count: 0,
			key_min: SeriesKey::new(u64::MAX),
			key_max: SeriesKey::new(0),
		}
	}

	pub fn record(&mut self, key: u64) {
		self.count += 1;
		self.key_min = self.key_min.min(SeriesKey::new(key));
		self.key_max = self.key_max.max(SeriesKey::new(key));
	}
}

impl Default for SeriesDeleteTally {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesInsertTally {
	pub count: u64,
	pub key_min: u64,
	pub key_max: u64,
}

impl SeriesInsertTally {
	pub fn new() -> Self {
		Self {
			count: 0,
			key_min: u64::MAX,
			key_max: 0,
		}
	}

	pub fn record(&mut self, key: u64) {
		self.count += 1;
		self.key_min = self.key_min.min(key);
		self.key_max = self.key_max.max(key);
	}
}

impl Default for SeriesInsertTally {
	fn default() -> Self {
		Self::new()
	}
}

pub fn apply_series_metadata_after_insert(
	metadata: &mut SeriesPartitionMetadata,
	tally: &SeriesInsertTally,
	written_at: DateTime,
) {
	if tally.count == 0 {
		return;
	}
	if metadata.row_count == 0 {
		metadata.oldest_key = tally.key_min;
		metadata.newest_key = tally.key_max;
	} else {
		metadata.oldest_key = metadata.oldest_key.min(tally.key_min);
		metadata.newest_key = metadata.newest_key.max(tally.key_max);
	}
	metadata.dirty_from_key = metadata.dirty_from_key.min(tally.key_min);
	metadata.dirty_to_key = metadata.dirty_to_key.max(tally.key_max.saturating_add(1));
	metadata.row_count += tally.count;
	metadata.last_write_at = metadata.last_write_at.max(written_at);
}

pub fn apply_series_metadata_after_delete(metadata: &mut SeriesPartitionMetadata, tally: &SeriesDeleteTally) {
	metadata.row_count = metadata.row_count.saturating_sub(tally.count);
	if metadata.row_count == 0 {
		metadata.oldest_key = 0;
		metadata.newest_key = 0;
	}
	if tally.count > 0 {
		metadata.dirty_from_key = metadata.dirty_from_key.min(tally.key_min.key());
		metadata.dirty_to_key = metadata.dirty_to_key.max(tally.key_max.key().saturating_add(1));
	}
}

#[cfg(test)]
mod tests;
