// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod drain;

use std::{collections::VecDeque, ops::Bound, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{dictionary::Dictionary, storage::StorageId},
		resolved::table::ResolvedTable,
	},
	key::{
		any::TaggedKey,
		row::{
			RowKeyRange, StorageRowKey,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
		},
	},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{
		partition::{Partition, PartitionSpan},
		row_number::RowNumber,
		system_columns::SystemColumn,
	},
};
use tracing::instrument;

use super::{
	merge::{MergeLayout, PartitionMerge},
	scan_detail, source_system_columns, storage_partitioned_row, storage_row,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

pub struct TableScanNode {
	table: ResolvedTable,
	context: Arc<QueryContext>,

	stored: StoredRows,
	ready: VecDeque<Row>,
	resume: Resume,
	exhausted: bool,

	partition: Option<Partition>,

	span: Option<PartitionSpan>,

	pending: Option<VecDeque<Partition>>,

	advanced: bool,

	system_columns: Vec<SystemColumn>,

	oldest_first: bool,

	merge: Option<PartitionMerge>,
}

impl TableScanNode {
	pub fn new(
		table: ResolvedTable,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let columns = table.columns();
		let dictionaries = find_dictionaries(columns, &context, rx)?;
		let system_columns = table_system_columns(&table);
		let stored = table_rows(&table, dictionaries, &system_columns)?;
		let resume = first_resume(&table);
		let ready = VecDeque::new();

		let node = Self {
			table,
			context,
			stored,
			ready,
			resume,
			exhausted: false,
			partition,
			span: None,
			pending: None,
			advanced: false,
			system_columns,
			oldest_first: false,
			merge: None,
		};
		Ok(node)
	}

	pub fn with_partitions(
		table: ResolvedTable,
		partitions: Vec<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let mut pending = VecDeque::from(partitions);
		let first = pending.pop_front();
		let mut node = Self::new(table, first, context, rx)?;
		node.pending.replace(pending);
		Ok(node)
	}

	fn scan_partition_list<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		storage: StorageId,
		scope: RangeScope,
		batch_size: u64,
		mut last: Option<StoragePartitionedRowKey>,
	) -> Result<(ScannedBatch, Option<StoragePartitionedRowKey>), ValueError> {
		let mut batch = ScannedBatch::default();
		loop {
			let Some(partition) = self.partition.clone() else {
				batch.exhausted = true;
				return Ok((batch, None));
			};
			let room = batch_size - batch.rows.len() as u64;
			let cursor = PartitionCursor {
				partition: Some(partition),
				span: None,
				last,
			};
			let (start, end) = cursor.bounds();
			let (scanned, new_last) = {
				let mut stream = rx.range_partitioned_row(storage, start, end, scope, room as usize)?;
				Self::drain_batch_partitioned(&mut stream, room)?
			};
			let partition_done = scanned.exhausted;
			batch.rows.extend(scanned.rows);
			batch.row_numbers.extend(scanned.row_numbers);
			batch.partitions.extend(scanned.partitions);
			batch.commit_versions.extend(scanned.commit_versions);
			if !partition_done {
				return Ok((batch, new_last));
			}
			self.partition = self.pending.as_mut().and_then(VecDeque::pop_front);
			self.advanced = true;
			last = None;
			if batch.rows.len() as u64 >= batch_size {
				batch.exhausted = self.partition.is_none();
				return Ok((batch, None));
			}
		}
	}

	pub(crate) fn oldest_first(mut self) -> Self {
		self.oldest_first = true;
		self
	}

	pub(crate) fn keep_dictionary_ids(mut self) -> Self {
		self.stored.keep_dictionary_ids();
		self
	}

	pub(crate) fn exhausted(mut self) -> Self {
		self.partition = None;
		self.pending = Some(VecDeque::new());
		self
	}

	pub(crate) fn within(mut self, span: PartitionSpan) -> Self {
		self.span = Some(span);
		self
	}
}

fn table_system_columns(table: &ResolvedTable) -> Vec<SystemColumn> {
	source_system_columns(!table.def().partition_by.is_empty(), table.def().time != TimeSource::None, true, false)
}

fn first_resume(table: &ResolvedTable) -> Resume {
	if table.def().partition_by.is_empty() {
		Resume::Row(None)
	} else {
		Resume::Partitioned(None)
	}
}

fn table_rows(
	table: &ResolvedTable,
	dictionaries: Vec<Option<Dictionary>>,
	system_columns: &[SystemColumn],
) -> Result<StoredRows, ValueError> {
	let mut entries = stored_entries(table.columns(), 0, stored_reads(table.columns(), dictionaries))?;
	entries.extend(system_entries(system_columns));
	StoredRows::new(format!("table {}", table.def().name), entries)
}

#[derive(Clone)]
enum Resume {
	Row(Option<StorageRowKey>),
	Partitioned(Option<StoragePartitionedRowKey>),
}

#[derive(Default)]
pub(crate) struct ScannedBatch {
	rows: Vec<EncodedBytes>,
	row_numbers: Vec<RowNumber>,
	partitions: Vec<Partition>,
	commit_versions: Vec<u64>,
	exhausted: bool,
}

struct PartitionCursor {
	partition: Option<Partition>,
	span: Option<PartitionSpan>,
	last: Option<StoragePartitionedRowKey>,
}

impl PartitionCursor {
	fn bounds(&self) -> (Bound<StoragePartitionedRowKey>, Bound<StoragePartitionedRowKey>) {
		let (span_start, span_end) = match &self.span {
			Some(span) => StoragePartitionedRowKey::span_bounds(span),
			None => (Bound::Unbounded, Bound::Unbounded),
		};
		let start = match (self.last.clone(), self.partition.clone()) {
			(Some(key), _) => Bound::Excluded(key),
			(None, Some(partition)) => {
				Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MAX)))
			}
			(None, None) => span_start,
		};
		let end = match self.partition.clone() {
			Some(partition) => {
				Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MIN)))
			}
			None => span_end,
		};
		(start, end)
	}
}

impl QueryNode for TableScanNode {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		while self.needs_batch() {
			self.fetch(rx)?;
		}
		let row = self.ready.pop_front();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("TableScanNode", scan_detail(self.table.fully_qualified_name(), self.span.as_ref()))
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

impl TableScanNode {
	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::fetch")]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let (scanned, next_resume) = self.scan(rx)?;

		if scanned.exhausted || scanned.rows.is_empty() {
			self.finish();
		}
		if scanned.rows.is_empty() {
			return Ok(());
		}

		self.resume = next_resume;

		let fetched = self.stamp_rows(scanned)?;
		self.store_rows(rx, fetched)
	}

	fn scan(&mut self, rx: &mut Transaction<'_>) -> Result<(ScannedBatch, Resume), ValueError> {
		match self.resume.clone() {
			Resume::Partitioned(last) if self.pending.is_some() => self.scan_pending(rx, last),
			Resume::Partitioned(_) if self.oldest_first => self.scan_merged(rx),
			Resume::Partitioned(last) => self.scan_partition(rx, last),
			Resume::Row(last) if self.oldest_first => self.scan_oldest_rows(rx, last),
			Resume::Row(last) => self.scan_newest_rows(rx, last),
		}
	}

	fn storage(&self) -> StorageId {
		self.table.def().id.into()
	}

	fn scan_pending(
		&mut self,
		rx: &mut Transaction<'_>,
		last: Option<StoragePartitionedRowKey>,
	) -> Result<(ScannedBatch, Resume), ValueError> {
		let batch_size = self.context.batch_size;
		let storage = self.storage();
		let (scanned, new_last) = self.scan_partition_list(rx, storage, RangeScope::All, batch_size, last)?;
		let resume = Resume::Partitioned(new_last);
		let batch = (scanned, resume);
		Ok(batch)
	}

	fn scan_merged(&mut self, rx: &mut Transaction<'_>) -> Result<(ScannedBatch, Resume), ValueError> {
		let batch_size = self.context.batch_size;
		let storage: StorageId = self.table.def().id.into();
		let partition = self.partition.clone();
		let merge = self.merge.get_or_insert_with(|| {
			PartitionMerge::new(
				MergeLayout::Row,
				storage,
				partition.map(|partition| PartitionedRowKey::partition_range(storage, partition)),
			)
		});
		let rows = merge.next(rx, batch_size)?;
		let (scanned, new_last) =
			Self::drain_batch_partitioned(&mut rows.into_iter().map(storage_partitioned_row), batch_size)?;
		Ok((scanned, Resume::Partitioned(new_last)))
	}

	fn scan_partition(
		&self,
		rx: &mut Transaction<'_>,
		last: Option<StoragePartitionedRowKey>,
	) -> Result<(ScannedBatch, Resume), ValueError> {
		let batch_size = self.context.batch_size;
		let storage: StorageId = self.table.def().id.into();
		let cursor = PartitionCursor {
			partition: self.partition.clone(),
			span: self.span.clone(),
			last,
		};
		let (start, end) = cursor.bounds();
		let mut stream = rx.range_partitioned_row(storage, start, end, RangeScope::All, batch_size as usize)?;
		let (scanned, new_last) = Self::drain_batch_partitioned(&mut stream, batch_size)?;
		Ok((scanned, Resume::Partitioned(new_last)))
	}

	fn scan_oldest_rows(
		&self,
		rx: &mut Transaction<'_>,
		last: Option<StorageRowKey>,
	) -> Result<(ScannedBatch, Resume), ValueError> {
		let batch_size = self.context.batch_size;
		let storage: StorageId = self.table.def().id.into();
		let last_key = last.map(|key| TaggedKey::Row(key.with_storage(storage)));
		let range = RowKeyRange::scan_range_rev(storage, last_key.as_ref());
		let mut stream =
			rx.range_rev(range, RangeScope::All, batch_size as usize)?.map(|row| row.and_then(storage_row));
		let (scanned, new_last) = Self::drain_batch_row(&mut stream, batch_size)?;
		Ok((scanned, Resume::Row(new_last)))
	}

	fn scan_newest_rows(
		&self,
		rx: &mut Transaction<'_>,
		last: Option<StorageRowKey>,
	) -> Result<(ScannedBatch, Resume), ValueError> {
		let batch_size = self.context.batch_size;
		let storage: StorageId = self.table.def().id.into();
		let start = match last {
			Some(key) => Bound::Excluded(key),
			None => Bound::Unbounded,
		};
		let mut stream =
			rx.range_row(storage, start, Bound::Unbounded, RangeScope::All, batch_size as usize)?;
		let (scanned, new_last) = Self::drain_batch_row(&mut stream, batch_size)?;
		Ok((scanned, Resume::Row(new_last)))
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.exhausted
	}

	fn finish(&mut self) {
		self.exhausted = true;
	}

	fn stamp_rows(&self, scanned: ScannedBatch) -> Result<Vec<Fetched>, ValueError> {
		let mut partitions = scanned.partitions.into_iter();
		let mut fetched = Vec::with_capacity(scanned.rows.len());
		for ((bytes, row_number), commit_version) in
			scanned.rows.into_iter().zip(scanned.row_numbers).zip(scanned.commit_versions)
		{
			fetched.push(Fetched {
				bytes,
				row_number,
				stamps: system_stamps(
					&self.system_columns,
					row_number,
					partitions.next(),
					Some(commit_version),
				)?,
			});
		}
		Ok(fetched)
	}

	fn store_rows(&mut self, rx: &mut Transaction<'_>, fetched: Vec<Fetched>) -> Result<(), ValueError> {
		self.ready = self.stored.rows(rx, &self.context, fetched)?;
		Ok(())
	}
}
