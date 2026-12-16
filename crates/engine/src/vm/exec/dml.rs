// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::internal_error;
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	flow_sync::{load_flow_diff_need, sync_transactional_views},
	vm::{
		instruction::dml::{
			dictionary_insert::DictionaryInsertWrite, input::DmlInput, queue_insert::QueueInsertWrite,
			ringbuffer_delete::RingBufferDeleteWrite, ringbuffer_insert::RingBufferInsertWrite,
			ringbuffer_update::RingBufferUpdateWrite, series_delete::SeriesDeleteWrite,
			series_insert::SeriesInsertWrite, series_update::SeriesUpdateWrite,
			table_delete::TableDeleteWrite, table_insert::TableInsertWrite, table_update::TableUpdateWrite,
		},
		services::Services,
		vm::{Vm, suspend::Suspended},
	},
};

fn reject_query_txn(tx: &Transaction<'_>) -> Result<(), ValueError> {
	if matches!(tx, Transaction::Query(_)) {
		return Err(internal_error!("Mutation operations cannot be executed in a query transaction"));
	}
	Ok(())
}

pub(crate) enum DmlWrite {
	TableInsert(TableInsertWrite),
	TableUpdate(TableUpdateWrite),
	TableDelete(TableDeleteWrite),
	DictionaryInsert(DictionaryInsertWrite),
	QueueInsert(QueueInsertWrite),
	RingBufferInsert(RingBufferInsertWrite),
	RingBufferUpdate(RingBufferUpdateWrite),
	RingBufferDelete(RingBufferDeleteWrite),
	SeriesInsert(SeriesInsertWrite),
	SeriesUpdate(SeriesUpdateWrite),
	SeriesDelete(SeriesDeleteWrite),
}

impl DmlWrite {
	fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &mut SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		match self {
			DmlWrite::TableInsert(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::TableUpdate(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::TableDelete(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::DictionaryInsert(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::QueueInsert(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::RingBufferInsert(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::RingBufferUpdate(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::RingBufferDelete(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::SeriesInsert(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::SeriesUpdate(write) => write.write(services, txn, symbols, layout, rows),
			DmlWrite::SeriesDelete(write) => write.write(services, txn, symbols, layout, rows),
		}
	}
}

impl Vm {
	pub(crate) fn exec_dml<F>(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		prepare: F,
	) -> Result<Suspended, ValueError>
	where
		F: FnOnce(
			&Arc<Services>,
			&mut Transaction<'_>,
			&SymbolTable,
			IdentityId,
		) -> Result<(DmlInput, DmlWrite), ValueError>,
	{
		reject_query_txn(tx)?;
		let mut txn = tx.reborrow();
		load_flow_diff_need(&services.catalog, &mut txn)?;
		let (input, write) = prepare(services, &mut txn, &self.symbols, self.identity)?;
		Ok(Suspended::Dml {
			input,
			write,
		})
	}

	pub(crate) fn finish_dml(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		input: DmlInput,
		write: DmlWrite,
	) -> Result<(), ValueError> {
		let (node, rows) = input.finish();
		let mut txn = tx.reborrow();
		let result = write.write(services, &mut txn, &mut self.symbols, node.layout(), &rows)?;
		sync_transactional_views(services, txn)?;
		self.stack.push(result);
		Ok(())
	}
}
