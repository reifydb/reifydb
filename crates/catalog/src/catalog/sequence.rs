// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::interface::catalog::{
	id::{
		buffer::{QueueId, RingBufferId, SeriesId},
		column::ColumnId,
		index::SequenceId,
		object::TableId,
	},
	object::ObjectId,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, row_number::RowNumber},
};
use tracing::instrument;

use crate::{
	CatalogStore,
	catalog::Catalog,
	store::sequence::{Sequence, column::ColumnSequence, generator::SequenceTransaction, row::RowSequence},
};

impl Catalog {
	#[instrument(name = "catalog::sequence::find", level = "trace", skip(self, txn))]
	pub fn find_sequence(&self, txn: &mut Transaction<'_>, id: SequenceId) -> Result<Option<Sequence>, ValueError> {
		CatalogStore::find_sequence(txn, id)
	}

	#[instrument(name = "catalog::sequence::get", level = "trace", skip(self, txn))]
	pub fn get_sequence(&self, txn: &mut Transaction<'_>, id: SequenceId) -> Result<Sequence, ValueError> {
		CatalogStore::get_sequence(txn, id)
	}

	#[instrument(name = "catalog::sequence::list", level = "trace", skip(self, txn))]
	pub fn list_sequences(&self, txn: &mut Transaction<'_>) -> Result<Vec<Sequence>, ValueError> {
		CatalogStore::list_sequences(txn)
	}

	#[instrument(name = "catalog::sequence::next_row_number_batch", level = "trace", skip(self, txn))]
	pub fn next_row_number_batch(
		&self,
		txn: &mut impl SequenceTransaction,
		table: TableId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		RowSequence::next_row_number_batch(txn, table, count)
	}

	#[instrument(name = "catalog::sequence::reserve_ringbuffer_row_numbers", level = "trace", skip(self, txn))]
	pub fn reserve_ringbuffer_row_numbers(
		&self,
		txn: &mut impl SequenceTransaction,
		ringbuffer: RingBufferId,
		count: u64,
	) -> Result<RowNumber, ValueError> {
		RowSequence::reserve_ringbuffer_row_numbers(txn, ringbuffer, count)
	}

	#[instrument(name = "catalog::sequence::reserve_series_row_numbers", level = "trace", skip(self, txn))]
	pub fn reserve_series_row_numbers(
		&self,
		txn: &mut impl SequenceTransaction,
		series: SeriesId,
		count: u64,
	) -> Result<RowNumber, ValueError> {
		RowSequence::reserve_series_row_numbers(txn, series, count)
	}

	#[instrument(name = "catalog::sequence::next_row_number_batch_for_queue", level = "trace", skip(self, txn))]
	pub fn next_row_number_batch_for_queue(
		&self,
		txn: &mut impl SequenceTransaction,
		queue: QueueId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		RowSequence::next_row_number_batch_for_queue(txn, queue, count)
	}

	#[instrument(name = "catalog::sequence::column_sequence_next_values", level = "trace", skip(self, txn, object))]
	pub fn column_sequence_next_values(
		&self,
		txn: &mut impl SequenceTransaction,
		object: impl Into<ObjectId>,
		column: ColumnId,
		count: u64,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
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
