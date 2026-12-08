// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::TimeSource,
	error::diagnostic::{internal::internal, query::no_column_block},
	interface::resolved::table::ResolvedTable,
};
use reifydb_store_column::store::ColumnStore;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::{
	query::{QueryContext, QueryNode},
	scan::{
		column_block_sequence::BlockSequenceReader,
		source_system_columns,
		stored::{StoredRead, overlay_layout, split_against, stored_entries, system_entries},
	},
};

enum ScanState {
	Unopened,
	Reading(Box<BlockSequenceReader>),
	Done,
}

pub struct ColumnTableScanNode {
	table: ResolvedTable,
	context: Arc<QueryContext>,
	layout: RowLayout,
	ready: VecDeque<Row>,
	state: ScanState,
}

impl ColumnTableScanNode {
	pub fn new(table: ResolvedTable, context: Arc<QueryContext>) -> Result<Self, ValueError> {
		let system_columns = source_system_columns(
			!table.def().partition_by.is_empty(),
			table.def().time != TimeSource::None,
			true,
			false,
		);
		let reads = table.columns().iter().map(|_| StoredRead::Plain);
		let mut entries = stored_entries(table.columns(), 0, reads)?;
		entries.extend(system_entries(&system_columns));
		let layout = overlay_layout(entries, format!("column table {}", table.def().name))?;
		Ok(Self {
			table,
			context,
			layout,
			ready: VecDeque::new(),
			state: ScanState::Unopened,
		})
	}

	fn open(&self, rx: &mut Transaction<'_>) -> Result<ScanState, ValueError> {
		let services = &self.context.services;
		let name = self.table.fully_qualified_name();

		let block = services.catalog.find_latest_column_block_for_table(rx, self.table.def().id)?.ok_or_else(
			|| ValueError(Box::new(no_column_block(self.table.identifier().clone(), "table", &name))),
		)?;

		let store = services.ioc.try_resolve::<Arc<ColumnStore>>().ok_or_else(|| {
			ValueError(Box::new(internal(format!(
				"column store is not registered, cannot read table {}",
				name
			))))
		})?;

		Ok(ScanState::Reading(Box::new(BlockSequenceReader::new(
			store,
			vec![block],
			self.context.batch_size as usize,
		))))
	}
}

impl QueryNode for ColumnTableScanNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		loop {
			if let Some(row) = self.ready.pop_front() {
				return Ok(Some(row));
			}
			if matches!(self.state, ScanState::Unopened) {
				self.state = self.open(rx)?;
			}
			let ScanState::Reading(reader) = &mut self.state else {
				return Ok(None);
			};
			match reader.next()? {
				Some(batch) => {
					self.ready = split_against(
						&self.layout,
						&batch,
						&format!("a column block of table {}", self.table.def().name),
					)?
				}
				None => self.state = ScanState::Done,
			}
		}
	}
}
