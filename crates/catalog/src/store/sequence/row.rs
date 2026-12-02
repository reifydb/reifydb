// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			object::TableId,
		},
		storage::StorageId,
	},
	key::row::meta::RowSequenceKey,
};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use super::generator::SequenceTransaction;
use crate::store::sequence::generator::u64::GeneratorU64;

pub struct RowSequence {}

impl RowSequence {
	pub(crate) fn next_row_number_batch(
		txn: &mut impl SequenceTransaction,
		table: TableId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		Self::next_row_number_batch_for_source(txn, StorageId::from(table), count)
	}

	pub(crate) fn reserve_ringbuffer_row_numbers(
		txn: &mut impl SequenceTransaction,
		ringbuffer: RingBufferId,
		count: u64,
	) -> Result<RowNumber, ValueError> {
		let last = GeneratorU64::next_batched(
			txn,
			&RowSequenceKey::new(StorageId::from(ringbuffer)),
			None,
			count,
		)?;
		Ok(RowNumber(last + 1 - count))
	}

	pub(crate) fn reserve_series_row_numbers(
		txn: &mut impl SequenceTransaction,
		series: SeriesId,
		count: u64,
	) -> Result<RowNumber, ValueError> {
		let last =
			GeneratorU64::next_batched(txn, &RowSequenceKey::new(StorageId::series(series)), None, count)?;
		Ok(RowNumber(last + 1 - count))
	}

	pub(crate) fn next_row_number_batch_for_queue(
		txn: &mut impl SequenceTransaction,
		queue: QueueId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		Self::next_row_number_batch_for_source(txn, StorageId::from(queue), count)
	}

	fn next_row_number_batch_for_source(
		txn: &mut impl SequenceTransaction,
		storage: StorageId,
		count: u64,
	) -> Result<Vec<RowNumber>, ValueError> {
		let last_row_number = GeneratorU64::next_batched(txn, &RowSequenceKey::new(storage), None, count)?;

		let first_row_number = last_row_number.saturating_sub(count - 1);

		let row_numbers = (0..count).map(|offset| RowNumber(first_row_number + offset)).collect();

		Ok(row_numbers)
	}
}
