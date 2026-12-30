// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::sequence::Sequence;
use reifydb_model::interface::catalog::{
	id::{
		buffer::{QueueId, RingBufferId, SeriesId},
		column::ColumnId,
		index::SequenceId,
		object::TableId,
	},
	object::ObjectId,
	storage::StorageId,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{single::SingleTransaction, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, row_number::RowNumber},
};
use tracing::instrument;

use crate::{
	CatalogStore,
	catalog::CatalogImpl,
	row_sequence::storage::{SingleRowSequenceStorage, TxnRowSequenceStorage},
	store::sequence::{column::ColumnSequence, generator::SequenceTransaction},
};

impl CatalogImpl {
	#[instrument(name = "catalog::sequence::get", level = "trace", skip(self, txn))]
	pub fn get_sequence(&self, txn: &mut Transaction<'_>, id: SequenceId) -> Result<Sequence, ValueError> {
		CatalogStore::get_sequence(txn, id)
	}

	#[instrument(name = "catalog::sequence::next_row_number_batch", level = "trace", skip(self, txn))]
	pub fn next_row_number_batch(
		&self,
		txn: &mut impl SequenceTransaction,
		table: TableId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		self.reserve_row_number_batch(txn, StorageId::from(table), count)
	}

	#[instrument(name = "catalog::sequence::reserve_ringbuffer_row_numbers", level = "trace", skip(self, txn))]
	pub fn reserve_ringbuffer_row_numbers(
		&self,
		txn: &mut impl SequenceTransaction,
		ringbuffer: RingBufferId,
		count: u64,
	) -> Result<RowNumber, ValueError> {
		self.reserve_row_numbers(txn, StorageId::from(ringbuffer), count).map(RowNumber)
	}

	#[instrument(name = "catalog::sequence::reserve_series_row_numbers", level = "trace", skip(self, txn))]
	pub fn reserve_series_row_numbers(
		&self,
		txn: &mut impl SequenceTransaction,
		series: SeriesId,
		count: u64,
	) -> Result<RowNumber, ValueError> {
		self.reserve_row_numbers(txn, StorageId::series(series), count).map(RowNumber)
	}

	#[instrument(name = "catalog::sequence::next_row_number_batch_for_queue", level = "trace", skip(self, txn))]
	pub fn next_row_number_batch_for_queue(
		&self,
		txn: &mut impl SequenceTransaction,
		queue: QueueId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		self.reserve_row_number_batch(txn, StorageId::from(queue), count)
	}

	#[instrument(name = "catalog::sequence::write_back_row_sequences", level = "info", skip_all)]
	pub fn write_back_row_sequences(
		&self,
		single: &SingleTransaction,
		ctx: &Arc<TransactionContext>,
	) -> Result<(), ValueError> {
		self.cache.row_sequences.write_back(&mut SingleRowSequenceStorage::new(single, ctx))
	}

	#[instrument(name = "catalog::sequence::forget_row_sequence", level = "debug", skip(self, single))]
	pub fn forget_row_sequence(
		&self,
		single: Option<(&SingleTransaction, &Arc<TransactionContext>)>,
		storage: StorageId,
	) -> Result<(), ValueError> {
		let mut store = single.map(|(single, ctx)| SingleRowSequenceStorage::new(single, ctx));
		self.cache.row_sequences.forget(store.as_mut(), storage)
	}

	fn reserve_row_numbers(
		&self,
		txn: &mut impl SequenceTransaction,
		storage: StorageId,
		count: u64,
	) -> Result<u64, ValueError> {
		self.cache.row_sequences.reserve(&mut TxnRowSequenceStorage(txn), storage, count)
	}

	fn reserve_row_number_batch(
		&self,
		txn: &mut impl SequenceTransaction,
		storage: StorageId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		let first = self.reserve_row_numbers(txn, storage, count)?;
		Ok((0..count).map(|offset| RowNumber(first + offset)).collect())
	}

	#[instrument(name = "catalog::sequence::column_sequence_next_values", level = "trace", skip(self, txn, object))]
	pub fn column_sequence_next_values(
		&self,
		txn: &mut impl SequenceTransaction,
		object: impl Into<ObjectId>,
		column: ColumnId,
		count: u64,
	) -> Result<Vec<Value>, ValueError> {
		ColumnSequence::next_values(txn, object, column, count)
	}

	#[instrument(name = "catalog::sequence::column_sequence_set_value", level = "trace", skip(self, txn, object))]
	pub fn column_sequence_set_value(
		&self,
		txn: &mut impl SequenceTransaction,
		object: impl Into<ObjectId>,
		column: ColumnId,
		value: Value,
	) -> Result<(), ValueError> {
		ColumnSequence::set_value(txn, object, column, value)
	}
}
