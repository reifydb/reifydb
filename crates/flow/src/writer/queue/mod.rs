// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{delta::SetPre, interface::catalog::storage::StorageId, key::row::RowKey};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::txn::StorageTransaction;

pub struct QueueWriter<'a, T: StorageTransaction> {
	txn: &'a mut T,
	storage: StorageId,
}

impl<'a, T: StorageTransaction> QueueWriter<'a, T> {
	pub fn new(txn: &'a mut T, storage: StorageId) -> Self {
		Self {
			txn,
			storage,
		}
	}

	pub fn insert(&mut self, rows: impl IntoIterator<Item = (RowNumber, EncodedBytes)>) -> Result<(), ValueError> {
		let storage = self.storage;
		self.txn.set_with_pre(
			rows.into_iter()
				.map(|(row, bytes)| (RowKey::new(storage, row).into(), bytes, SetPre::Absent))
				.collect(),
		)
	}
}

#[cfg(test)]
mod tests;
