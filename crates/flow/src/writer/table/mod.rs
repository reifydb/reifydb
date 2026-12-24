// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_model::{
	delta::SetPre,
	interface::catalog::storage::StorageId,
	key::{
		any::TaggedKey,
		row::{RowKey, partitioned::PartitionedRowKey},
		sort_run::SortRun,
	},
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::{
	operator::sink::view::{partitioned_key, sorted_view_key},
	txn::{FlowStorageTransaction, StorageTransaction},
	writer::Written,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRowAddress {
	pub storage: StorageId,
	pub partition: Option<Partition>,
	pub row: RowNumber,
}

impl TableRowAddress {
	pub fn encoded(self, run: Option<SortRun>) -> EncodedKey {
		match self.partition {
			Some(partition) => partitioned_key(self.storage, run, partition, self.row),
			None => sorted_view_key(self.storage, run, self.row),
		}
	}

	pub fn tagged(self) -> TaggedKey {
		match self.partition {
			Some(partition) => PartitionedRowKey::new(self.storage, partition, self.row).into(),
			None => RowKey::new(self.storage, self.row).into(),
		}
	}
}

pub struct TableWriter<'a, T: StorageTransaction> {
	txn: &'a mut T,
}

impl<'a, T: StorageTransaction> TableWriter<'a, T> {
	pub fn new(txn: &'a mut T) -> Self {
		Self {
			txn,
		}
	}

	pub fn insert(
		&mut self,
		rows: Vec<(TaggedKey, EncodedBytes)>,
		index: Vec<(TaggedKey, EncodedBytes)>,
	) -> Result<Written, ValueError> {
		let mut written = Vec::with_capacity(rows.len());
		let mut entries = Vec::with_capacity(rows.len() + index.len());
		for (key, row) in rows {
			written.push(row.clone());
			entries.push((key, row, SetPre::Absent));
		}
		entries.extend(index.into_iter().map(|(key, row)| (key, row, SetPre::Unknown)));
		self.txn.set_with_pre(entries)?;
		Ok(Written {
			written,
			replaced: Vec::new(),
		})
	}

	pub fn update(&mut self, rows: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<Written, ValueError> {
		let written = rows.iter().map(|(_, row, _)| row.clone()).collect();
		self.txn.set_with_pre(rows)?;
		Ok(Written {
			written,
			replaced: Vec::new(),
		})
	}

	pub fn delete(&mut self, rows: Vec<(TaggedKey, EncodedBytes)>) -> Result<Written, ValueError> {
		let replaced = rows.iter().map(|(_, pre)| pre.clone()).collect();
		self.txn.remove_with_pre(rows)?;
		Ok(Written {
			written: Vec::new(),
			replaced,
		})
	}
}

pub struct FlowTableWriter<'a, T: FlowStorageTransaction> {
	txn: &'a mut T,
}

impl<'a, T: FlowStorageTransaction> FlowTableWriter<'a, T> {
	pub fn new(txn: &'a mut T) -> Self {
		Self {
			txn,
		}
	}

	pub fn insert(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.txn.set_absent(keys, rows)
	}

	pub fn update(&mut self, rows: Vec<(EncodedKey, EncodedKey, EncodedBytes)>) -> Result<(), ValueError> {
		let mut writes = KeyWrites::with_capacity(rows.len());
		for (pre_key, post_key, row) in rows {
			if pre_key.as_slice() != post_key.as_slice() {
				writes.put(pre_key, None);
			}
			writes.put(post_key, Some(row));
		}
		let (removes, set_keys, set_rows) = writes.split();
		if !removes.is_empty() {
			self.txn.remove(removes)?;
		}
		self.txn.set(set_keys, set_rows)
	}

	pub fn delete(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.txn.remove(keys)
	}
}

struct KeyWrites {
	writes: Vec<(EncodedKey, Option<EncodedBytes>)>,
	slots: HashMap<EncodedKey, usize>,
}

impl KeyWrites {
	fn with_capacity(capacity: usize) -> Self {
		Self {
			writes: Vec::with_capacity(capacity * 2),
			slots: HashMap::with_capacity(capacity * 2),
		}
	}

	fn put(&mut self, key: EncodedKey, row: Option<EncodedBytes>) {
		match self.slots.get(&key) {
			Some(&slot) => self.writes[slot].1 = row,
			None => {
				self.slots.insert(key.clone(), self.writes.len());
				self.writes.push((key, row));
			}
		}
	}

	fn split(self) -> (Vec<EncodedKey>, Vec<EncodedKey>, Vec<EncodedBytes>) {
		let mut removes = Vec::new();
		let mut set_keys = Vec::with_capacity(self.writes.len());
		let mut set_rows = Vec::with_capacity(self.writes.len());
		for (key, row) in self.writes {
			match row {
				Some(row) => {
					set_keys.push(key);
					set_rows.push(row);
				}
				None => removes.push(key),
			}
		}
		(removes, set_keys, set_rows)
	}
}

#[cfg(test)]
mod tests;
