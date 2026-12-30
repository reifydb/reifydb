// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::{
	id::{
		buffer::{QueueId, RingBufferId, SeriesId},
		column::ColumnId,
		index::SequenceId,
		object::{NamespaceId, TableId},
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

pub struct Sequence {
	pub id: SequenceId,
	pub namespace: NamespaceId,
	pub name: String,
	pub value: u64,
}

pub trait SequenceCatalog {
	fn get_sequence(&self, txn: &mut Transaction<'_>, id: SequenceId) -> Result<Sequence, ValueError>;

	fn next_row_number_batch(
		&self,
		txn: &mut Transaction<'_>,
		table: TableId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError>;

	fn reserve_ringbuffer_row_numbers(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer: RingBufferId,
		count: u64,
	) -> Result<RowNumber, ValueError>;

	fn reserve_series_row_numbers(
		&self,
		txn: &mut Transaction<'_>,
		series: SeriesId,
		count: u64,
	) -> Result<RowNumber, ValueError>;

	fn next_row_number_batch_for_queue(
		&self,
		txn: &mut Transaction<'_>,
		queue: QueueId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError>;

	fn write_back_row_sequences(
		&self,
		single: &SingleTransaction,
		ctx: &Arc<TransactionContext>,
	) -> Result<(), ValueError>;

	fn forget_row_sequence(
		&self,
		single: Option<(&SingleTransaction, &Arc<TransactionContext>)>,
		storage: StorageId,
	) -> Result<(), ValueError>;

	fn column_sequence_next_values(
		&self,
		txn: &mut Transaction<'_>,
		object: ObjectId,
		column: ColumnId,
		count: u64,
	) -> Result<Vec<Value>, ValueError>;

	fn column_sequence_set_value(
		&self,
		txn: &mut Transaction<'_>,
		object: ObjectId,
		column: ColumnId,
		value: Value,
	) -> Result<(), ValueError>;
}
