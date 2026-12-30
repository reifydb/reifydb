// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_flow::writer::queue::QueueWriter;
use reifydb_model::{interface::catalog::queue::Queue, key::queue::QueueKey};
use reifydb_transaction_api::{
	change::{QueueRowInsertion, RowChange},
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::transaction::operation::{storage::DmlTransaction, table::TableDml};

#[derive(Debug, Clone)]
pub struct QueueInsertRow {
	pub row_number: RowNumber,
	pub partition: Partition,
	pub key_hash: Option<u64>,
	pub not_before: Option<DateTime>,
	pub encoded: EncodedBytes,
}

pub trait QueueOperations {
	fn insert_queue(&mut self, queue: &Queue, rows: &[QueueInsertRow]) -> Result<(), ValueError>;
}

fn row_changes(queue: &Queue, rows: &[QueueInsertRow]) -> Vec<RowChange> {
	rows.iter()
		.map(|row| {
			RowChange::QueueInsert(QueueRowInsertion {
				queue_id: queue.id,
				partition: row.partition.clone(),
				key_hash: row.key_hash,
				row_number: row.row_number,
				not_before: row.not_before,
				encoded: row.encoded.clone(),
			})
		})
		.collect()
}

fn insert_rows<T: TableDml>(txn: &mut T, queue: &Queue, rows: &[QueueInsertRow]) -> Result<(), ValueError> {
	if rows.is_empty() {
		return Ok(());
	}
	txn.transaction().mark_read(&QueueKey::new(queue.id).into())?;

	write_rows(txn, queue, rows)?;
	let changes = row_changes(queue, rows);
	txn.track_row_change(&changes);
	Ok(())
}

fn write_rows<T>(transaction: &mut T, queue: &Queue, rows: &[QueueInsertRow]) -> Result<(), ValueError>
where
	T: TableDml,
{
	QueueWriter::new(&mut DmlTransaction::over(transaction.transaction()), queue.id.into())
		.insert(rows.iter().map(|row| (row.row_number, row.encoded.clone())))
}

impl QueueOperations for CommandTransaction {
	fn insert_queue(&mut self, queue: &Queue, rows: &[QueueInsertRow]) -> Result<(), ValueError> {
		insert_rows(self, queue, rows)
	}
}

impl QueueOperations for AdminTransaction {
	fn insert_queue(&mut self, queue: &Queue, rows: &[QueueInsertRow]) -> Result<(), ValueError> {
		insert_rows(self, queue, rows)
	}
}

impl QueueOperations for Transaction<'_> {
	fn insert_queue(&mut self, queue: &Queue, rows: &[QueueInsertRow]) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.insert_queue(queue, rows),
			Transaction::Admin(txn) => txn.insert_queue(queue, rows),
			Transaction::Test(t) => t.inner.insert_queue(queue, rows),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}
}

#[cfg(test)]
mod tests;
