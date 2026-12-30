// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	interface::{catalog::storage::StorageId, resolved::object::ResolvedObject},
	key::row::RowKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::vm::volcano::{
	query::{Next, QueryContext, QueryNode},
	row_lookup::{fetched, get_object_id, last_row_number, lookup_rows},
	scan::stored::{Fetched, StoredRows},
};

pub(crate) struct RowRangeScanNode {
	source: ResolvedObject,
	end: u64,
	context: Arc<QueryContext>,
	stored: StoredRows,
	system_columns: Vec<SystemColumn>,
	ready: VecDeque<Row>,
	current_row: u64,
	exhausted: bool,
}

impl RowRangeScanNode {
	pub fn new(
		source: ResolvedObject,
		start: u64,
		end: u64,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let (stored, system_columns) = lookup_rows(&source, &context, rx)?;
		let (end, exhausted) = match last_row_number(rx, get_object_id(&source)?)? {
			Some(last) => (end.min(last), false),
			None => (end, true),
		};

		Ok(Self {
			source,
			end,
			context,
			stored,
			system_columns,
			ready: VecDeque::new(),
			current_row: start,
			exhausted,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::range::fetch")]
	fn fetch_batch<'a>(
		&self,
		rx: &mut Transaction<'a>,
		object_id: StorageId,
		start: u64,
		end: u64,
	) -> Result<Vec<Fetched>, ValueError> {
		let mut found = Vec::new();

		for row_num in start..=end {
			let row_number = RowNumber(row_num);
			let encoded_key = RowKey::new(object_id, row_number);

			if let Some(multi_values) = rx.get(&[encoded_key.into()])?.pop().flatten() {
				found.push(fetched(
					&self.system_columns,
					multi_values.bytes,
					row_number,
					multi_values.version.0,
				)?);
			}
		}

		Ok(found)
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.exhausted && self.current_row <= self.end
	}

	fn load_batch(&mut self, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		let object_id = get_object_id(&self.source)?;
		let batch_end = self.next_batch_end();
		let found = self.fetch_batch(rx, object_id, self.current_row, batch_end)?;
		self.advance_past(batch_end);
		self.store_rows(rx, found)
	}

	fn next_batch_end(&self) -> u64 {
		let batch_size = self.context.batch_size as usize;
		self.current_row.saturating_add(batch_size as u64 - 1).min(self.end)
	}

	fn advance_past(&mut self, batch_end: u64) {
		match batch_end.checked_add(1) {
			Some(next_row) if next_row <= self.end => self.current_row = next_row,
			_ => self.exhausted = true,
		}
	}

	fn store_rows(&mut self, rx: &mut Transaction<'_>, found: Vec<Fetched>) -> Result<(), ValueError> {
		if !found.is_empty() {
			self.ready = self.stored.rows(rx, &self.context, found)?;
		}
		Ok(())
	}
}

impl QueryNode for RowRangeScanNode {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(name = "volcano::scan::range::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		while self.needs_batch() {
			self.load_batch(rx)?;
		}
		let row = self.ready.pop_front();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("RowRangeScanNode", self.source.name().to_string())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
