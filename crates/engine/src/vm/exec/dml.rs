// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{error::diagnostic::engine::command_session_required, internal_error};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, params::Params, return_error, value::identity::IdentityId};

use crate::{
	flow_sync::{load_flow_diff_need, sync_transactional_views},
	vm::{
		instruction::dml::{
			dictionary_insert::{DictionaryInsertWrite, prepare_insert_dictionary},
			input::DmlInput,
			queue_insert::{QueueInsertWrite, prepare_insert_queue},
			ringbuffer_delete::{RingBufferDeleteWrite, prepare_delete_ringbuffer},
			ringbuffer_insert::{RingBufferInsertWrite, prepare_insert_ringbuffer},
			ringbuffer_update::{RingBufferUpdateWrite, prepare_update_ringbuffer},
			series_delete::{SeriesDeleteWrite, prepare_delete_series},
			series_insert::{SeriesInsertWrite, prepare_insert_series},
			series_update::{SeriesUpdateWrite, prepare_update_series},
			table_delete::{TableDeleteWrite, prepare_delete_table},
			table_insert::{TableInsertWrite, prepare_insert_table},
			table_update::{TableUpdateWrite, prepare_update_table},
		},
		services::Services,
		vm::{Vm, suspend::Suspended},
		volcano::query::io::IoSlot,
	},
};

fn reject_query_txn(tx: &Transaction<'_>) -> Result<(), ValueError> {
	if matches!(tx, Transaction::Query(_)) {
		return_error!(command_session_required("Write operations cannot run in a query"));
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
			Option<IoSlot>,
		) -> Result<(DmlInput, DmlWrite), ValueError>,
	{
		reject_query_txn(tx)?;
		let mut txn = tx.reborrow();
		load_flow_diff_need(&services.catalog, &mut txn)?;
		let (input, write) = prepare(services, &mut txn, &self.symbols, self.identity, self.io.clone())?;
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

	pub(crate) fn exec_dml_instruction(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		instruction: &Instruction,
		params: &Params,
	) -> Result<Suspended, ValueError> {
		match instruction {
			Instruction::Delete(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_delete_table(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::TableDelete(write)))
			}),
			Instruction::DeleteRingBuffer(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_delete_ringbuffer(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::RingBufferDelete(write)))
			}),
			Instruction::DeleteSeries(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_delete_series(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::SeriesDelete(write)))
			}),
			Instruction::Update(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_update_table(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::TableUpdate(write)))
			}),
			Instruction::UpdateRingBuffer(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_update_ringbuffer(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::RingBufferUpdate(write)))
			}),
			Instruction::UpdateSeries(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_update_series(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::SeriesUpdate(write)))
			}),
			Instruction::InsertTable(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_insert_table(s, t, n.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::TableInsert(write)))
			}),
			Instruction::InsertDictionary(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_insert_dictionary(s, t, n.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::DictionaryInsert(write)))
			}),
			Instruction::InsertQueue(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_insert_queue(s, t, n.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::QueueInsert(write)))
			}),
			Instruction::InsertRingBuffer(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_insert_ringbuffer(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::RingBufferInsert(write)))
			}),
			Instruction::InsertSeries(n) => self.exec_dml(services, tx, |s, t, sym, caller, io| {
				prepare_insert_series(s, t, n.clone(), params.clone(), sym, caller, io)
					.map(|(input, write)| (input, DmlWrite::SeriesInsert(write)))
			}),
			_ => Err(internal_error!("Instruction is not a DML instruction")),
		}
	}
}
