// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod drain;

use std::{collections::VecDeque, ops::Bound, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, view::Row};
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
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::{
	merge::{MergeLayout, PartitionMerge},
	source_system_columns, storage_partitioned_row, storage_row,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::{
	layout::RowLayout,
	query::{QueryContext, QueryNode},
};

pub struct TableScanNode {
	table: ResolvedTable,
	context: Arc<QueryContext>,

	stored: StoredRows,
	ready: VecDeque<Row>,
	resume: Resume,
	exhausted: bool,

	partition: Option<Partition>,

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
		let dictionaries = find_dictionaries(table.columns(), &context, rx)?;
		let system_columns = source_system_columns(
			!table.def().partition_by.is_empty(),
			table.def().time != TimeSource::None,
			true,
			false,
		);
		let stored = table_rows(&table, dictionaries, &system_columns)?;

		let resume = if table.def().partition_by.is_empty() {
			Resume::Row(None)
		} else {
			Resume::Partitioned(None)
		};

		Ok(Self {
			table,
			context,
			stored,
			ready: VecDeque::new(),
			resume,
			exhausted: false,
			partition,
			pending: None,
			advanced: false,
			system_columns,
			oldest_first: false,
			merge: None,
		})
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
		node.pending = Some(pending);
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
			let Some(partition) = self.partition else {
				batch.exhausted = true;
				return Ok((batch, None));
			};
			let room = batch_size - batch.rows.len() as u64;
			let (start, end) = partitioned_bounds(Some(partition), last);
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

#[derive(Clone, Copy)]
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

fn partitioned_bounds(
	partition: Option<Partition>,
	last: Option<StoragePartitionedRowKey>,
) -> (Bound<StoragePartitionedRowKey>, Bound<StoragePartitionedRowKey>) {
	let start = match (last, partition) {
		(Some(key), _) => Bound::Excluded(key),
		(None, Some(partition)) => {
			Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MAX)))
		}
		(None, None) => Bound::Unbounded,
	};
	let end = match partition {
		Some(partition) => Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MIN))),
		None => Bound::Unbounded,
	};
	(start, end)
}

impl QueryNode for TableScanNode {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		loop {
			if let Some(row) = self.ready.pop_front() {
				return Ok(Some(row));
			}
			if self.exhausted {
				return Ok(None);
			}
			self.fetch(rx)?;
		}
	}
}

impl TableScanNode {
	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::fetch")]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let batch_size = self.context.batch_size;

		let scope = RangeScope::All;

		let storage: StorageId = self.table.def().id.into();

		let (scanned, next_resume) = match self.resume {
			Resume::Partitioned(last) if self.pending.is_some() => {
				let (scanned, new_last) =
					self.scan_partition_list(rx, storage, scope, batch_size, last)?;
				(scanned, Resume::Partitioned(new_last))
			}
			Resume::Partitioned(_) if self.oldest_first => {
				let partition = self.partition;
				let merge = self.merge.get_or_insert_with(|| {
					PartitionMerge::new(
						MergeLayout::Row,
						storage,
						partition.map(|partition| {
							PartitionedRowKey::partition_range(storage, partition)
						}),
					)
				});
				let rows = merge.next(rx, batch_size)?;
				let (scanned, new_last) = Self::drain_batch_partitioned(
					&mut rows.into_iter().map(storage_partitioned_row),
					batch_size,
				)?;
				(scanned, Resume::Partitioned(new_last))
			}
			Resume::Partitioned(last) => {
				let (start, end) = partitioned_bounds(self.partition, last);
				let (scanned, new_last) = {
					let mut stream = rx.range_partitioned_row(
						storage,
						start,
						end,
						scope,
						batch_size as usize,
					)?;
					Self::drain_batch_partitioned(&mut stream, batch_size)?
				};
				(scanned, Resume::Partitioned(new_last))
			}
			Resume::Row(last) if self.oldest_first => {
				let last_key = last.map(|key| TaggedKey::Row(key.with_storage(storage)));
				let range = RowKeyRange::scan_range_rev(storage, last_key.as_ref());
				let (scanned, new_last) = {
					let mut stream = rx
						.range_rev(range, scope, batch_size as usize)?
						.map(|row| row.and_then(storage_row));
					Self::drain_batch_row(&mut stream, batch_size)?
				};
				(scanned, Resume::Row(new_last))
			}
			Resume::Row(last) => {
				let start = match last {
					Some(key) => Bound::Excluded(key),
					None => Bound::Unbounded,
				};
				let (scanned, new_last) = {
					let mut stream = rx.range_row(
						storage,
						start,
						Bound::Unbounded,
						scope,
						batch_size as usize,
					)?;
					Self::drain_batch_row(&mut stream, batch_size)?
				};
				(scanned, Resume::Row(new_last))
			}
		};

		if scanned.exhausted || scanned.rows.is_empty() {
			self.exhausted = true;
		}
		if scanned.rows.is_empty() {
			return Ok(());
		}

		self.resume = next_resume;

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
		self.ready = self.stored.rows(rx, &self.context, fetched)?;
		Ok(())
	}
}
