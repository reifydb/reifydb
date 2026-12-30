// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{interface::catalog::storage::StorageId, key::row::meta::RowSequenceKey};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::single::SingleTransaction;
use reifydb_value::error::ValueError;

use crate::{
	row_sequence::{Refill, RowSequenceStorage},
	store::sequence::generator::{SequenceTransaction, u64},
};

pub(crate) struct TxnRowSequenceStorage<'a, T: SequenceTransaction>(pub(crate) &'a mut T);

impl<T: SequenceTransaction> RowSequenceStorage for TxnRowSequenceStorage<'_, T> {
	fn load(&mut self, storage: StorageId) -> Result<Option<u64>, ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.0.begin_single_command([&key.encode()])?;
		let row = tx.get(from_ref(&key))?.remove(0);
		tx.rollback()?;
		row.map(|row| u64::decode(EncodedPodRow::view(&row.bytes))).transpose()
	}

	fn persist_durable(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.0.begin_single_command([&key.encode()])?;
		tx.set(vec![(key, u64::encode(value).into_bytes())])?;
		tx.commit_durable()
	}

	fn persist(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.0.begin_single_command([&key.encode()])?;
		tx.set(vec![(key, u64::encode(value).into_bytes())])?;
		tx.commit()
	}

	fn remove(&mut self, storage: StorageId) -> Result<(), ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.0.begin_single_command([&key.encode()])?;
		tx.remove(from_ref(&key))?;
		tx.commit()
	}

	fn refiller(&mut self) -> Option<Refill> {
		let txn = self.0.as_transaction();
		let single = txn.single().clone();
		let ctx = txn.context().clone();
		Some(Box::new(move |storage, value| {
			SingleRowSequenceStorage::new(&single, &ctx).persist_durable(storage, value)
		}))
	}
}

pub struct SingleRowSequenceStorage<'a> {
	single: &'a SingleTransaction,
	ctx: &'a Arc<TransactionContext>,
}

impl<'a> SingleRowSequenceStorage<'a> {
	pub fn new(single: &'a SingleTransaction, ctx: &'a Arc<TransactionContext>) -> Self {
		Self {
			single,
			ctx,
		}
	}
}

impl RowSequenceStorage for SingleRowSequenceStorage<'_> {
	fn load(&mut self, storage: StorageId) -> Result<Option<u64>, ValueError> {
		let encoded = RowSequenceKey::encoded(storage);
		let mut tx = self.single.begin_query(self.ctx, [&encoded])?;
		let row = tx.get(from_ref(&encoded))?.remove(0);
		row.map(|row| u64::decode(EncodedPodRow::view(&row.bytes))).transpose()
	}

	fn persist_durable(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.single.begin_command(self.ctx, [&key.encode()])?;
		tx.set(vec![(key, u64::encode(value).into_bytes())])?;
		tx.commit_durable()
	}

	fn persist(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.single.begin_command(self.ctx, [&key.encode()])?;
		tx.set(vec![(key, u64::encode(value).into_bytes())])?;
		tx.commit()
	}

	fn remove(&mut self, storage: StorageId) -> Result<(), ValueError> {
		let key = RowSequenceKey::new(storage);
		let mut tx = self.single.begin_command(self.ctx, [&key.encode()])?;
		tx.remove(from_ref(&key))?;
		tx.commit()
	}
}
