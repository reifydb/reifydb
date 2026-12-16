// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::{
	common::TimeSource,
	interface::{resolved::buffer::ResolvedQueue, store::MultiVersionRow},
	key::{any::TaggedKey, bound::TaggedKeyBoundRange, row::RowKeyRange},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::{
	source_system_columns,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

type DrainedBatch = (Vec<EncodedBytes>, Vec<RowNumber>, Option<TaggedKey>, bool);

pub struct QueueScan {
	queue: ResolvedQueue,
	stored: StoredRows,
	ready: VecDeque<Row>,
	last_key: Option<TaggedKey>,
	exhausted: bool,
	context: Arc<QueryContext>,
	system_columns: Vec<SystemColumn>,
}

impl QueueScan {
	pub fn new(
		queue: ResolvedQueue,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let system_columns = source_system_columns(false, queue.def().time != TimeSource::None, false, false);
		let dictionaries = find_dictionaries(queue.columns(), &context, rx)?;
		let mut entries = stored_entries(queue.columns(), 0, stored_reads(queue.columns(), dictionaries))?;
		entries.extend(system_entries(&system_columns));
		let stored = StoredRows::new(format!("queue {}", queue.def().name), entries)?;

		Ok(Self {
			queue,
			stored,
			ready: VecDeque::new(),
			last_key: None,
			exhausted: false,
			context,
			system_columns,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::queue::range_open")]
	fn open_range<'rx, 'tx>(
		rx: &'rx mut Transaction<'tx>,
		range: TaggedKeyBoundRange,
		batch_size: u64,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + 'rx>, ValueError>
	{
		rx.range_rev(range, RangeScope::All, batch_size as usize)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::queue::drain")]
	fn drain_batch(
		stream: &mut dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>>,
		batch_size: u64,
	) -> Result<DrainedBatch, ValueError> {
		let mut batch: Vec<EncodedBytes> = Vec::new();
		let mut row_numbers: Vec<RowNumber> = Vec::new();
		let mut new_last_key = None;
		let mut drained = false;

		for _ in 0..batch_size {
			match stream.next() {
				Some(Ok(multi)) => {
					if let TaggedKey::Row(key) = &multi.key {
						row_numbers.push(key.row);
						batch.push(multi.bytes);
						new_last_key = Some(multi.key);
					}
				}
				Some(Err(e)) => return Err(e),
				None => {
					drained = true;
					break;
				}
			}
		}

		Ok((batch, row_numbers, new_last_key, drained))
	}

	fn enqueue_order_range(&self) -> TaggedKeyBoundRange {
		RowKeyRange::scan_range(self.queue.def().id.into(), None).resume_before(self.last_key.as_ref())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::queue::fetch")]
	fn fetch(&mut self, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		let batch_size = self.context.batch_size;
		let range = self.enqueue_order_range();

		let (batch_rows, row_numbers, new_last_key, drained) = Self::scan_batch(rx, range, batch_size)?;

		if drained || batch_rows.is_empty() {
			self.finish();
		}
		if batch_rows.is_empty() {
			return Ok(());
		}

		self.last_key = new_last_key;

		let fetched = self.stamp_rows(batch_rows, row_numbers)?;
		self.store_rows(rx, fetched)
	}

	fn scan_batch(
		rx: &mut Transaction<'_>,
		range: TaggedKeyBoundRange,
		batch_size: u64,
	) -> Result<DrainedBatch, ValueError> {
		let mut stream = Self::open_range(rx, range, batch_size)?;
		Self::drain_batch(&mut stream, batch_size)
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.exhausted
	}

	fn finish(&mut self) {
		self.exhausted = true;
	}

	fn stamp_rows(&self, rows: Vec<EncodedBytes>, row_numbers: Vec<RowNumber>) -> Result<Vec<Fetched>, ValueError> {
		let mut fetched = Vec::with_capacity(rows.len());
		for (bytes, row_number) in rows.into_iter().zip(row_numbers) {
			fetched.push(Fetched {
				bytes,
				row_number,
				stamps: system_stamps(&self.system_columns, row_number, None, None)?,
			});
		}
		Ok(fetched)
	}

	fn store_rows(&mut self, rx: &mut Transaction<'_>, fetched: Vec<Fetched>) -> Result<(), ValueError> {
		self.ready = self.stored.rows(rx, &self.context, fetched)?;
		Ok(())
	}
}

impl QueryNode for QueueScan {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::queue::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		while self.needs_batch() {
			self.fetch(rx)?;
		}
		let row = self.ready.pop_front();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("QueueScan", self.queue.fully_qualified_name())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
