// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, ops::Bound, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::{
		catalog::{storage::StorageId, view::ViewStorageKind},
		resolved::view::ResolvedView,
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{
			RowKeyRange,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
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
	guard_view_read,
	merge::{MergeLayout, PartitionMerge},
	scan_detail, source_system_columns, storage_partitioned_row,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

type DrainedBatch = (Vec<EncodedBytes>, Vec<(RowNumber, Option<Partition>)>, Option<TaggedKey>, bool);

type DrainedPartitionedBatch =
	(Vec<EncodedBytes>, Vec<(RowNumber, Option<Partition>)>, Option<StoragePartitionedRowKey>, bool);

type ScannedBatch = (Vec<EncodedBytes>, Vec<(RowNumber, Option<Partition>)>, Resume, bool);

enum Resume {
	Key(Option<TaggedKey>),
	Partitioned(Option<StoragePartitionedRowKey>),
}

fn partitioned_bounds(
	partition: Option<Partition>,
	span: Option<&PartitionSpan>,
	last: Option<StoragePartitionedRowKey>,
) -> (Bound<StoragePartitionedRowKey>, Bound<StoragePartitionedRowKey>) {
	let (span_start, span_end) = match span {
		Some(span) => StoragePartitionedRowKey::span_bounds(span),
		None => (Bound::Unbounded, Bound::Unbounded),
	};
	let start = match (last, partition.clone()) {
		(Some(key), _) => Bound::Excluded(key),
		(None, Some(partition)) => {
			Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MAX)))
		}
		(None, None) => span_start,
	};
	let end = match partition {
		Some(partition) => Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MIN))),
		None => span_end,
	};
	(start, end)
}

fn resume_partitioned((batch, row_numbers, last_key, drained): DrainedPartitionedBatch) -> ScannedBatch {
	(batch, row_numbers, Resume::Partitioned(last_key), drained)
}

fn resume_keyed((batch, row_numbers, last_key, drained): DrainedBatch) -> ScannedBatch {
	(batch, row_numbers, Resume::Key(last_key), drained)
}

pub(crate) struct ViewScanNode {
	view: ResolvedView,
	context: Arc<QueryContext>,
	stored: StoredRows,
	ready: VecDeque<Row>,
	resume: Resume,
	exhausted: bool,
	sorted: bool,
	partitioned: bool,
	series: bool,
	partition: Option<Partition>,
	span: Option<PartitionSpan>,
	system_columns: Vec<SystemColumn>,
	oldest_first: bool,
	merge: Option<PartitionMerge>,
}

impl ViewScanNode {
	pub fn new(
		view: ResolvedView,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		guard_view_read(&view, rx, &context.services)?;
		let partitioned =
			!view.def().partition_by().is_empty() && view.def().storage_kind() != ViewStorageKind::Queue;
		let system_columns = source_system_columns(partitioned, false, false);
		let dictionaries = find_dictionaries(view.columns(), &context, rx)?;
		let mut entries = stored_entries(view.columns(), 0, stored_reads(view.columns(), dictionaries))?;
		entries.extend(system_entries(&system_columns));
		let stored = StoredRows::new(format!("view {}", view.def().name()), entries)?;
		let series = view.def().storage_kind() == ViewStorageKind::Series;
		let sorted = !view.def().sort().is_empty() && view.def().storage_kind() == ViewStorageKind::Table;

		let resume = if partitioned && !series && !sorted {
			Resume::Partitioned(None)
		} else {
			Resume::Key(None)
		};

		Ok(Self {
			view,
			context,
			stored,
			ready: VecDeque::new(),
			resume,
			exhausted: false,
			sorted,
			partitioned,
			series,
			partition,
			span: None,
			system_columns,
			oldest_first: false,
			merge: None,
		})
	}

	pub(crate) fn oldest_first(mut self) -> Self {
		self.oldest_first = !self.sorted;
		self
	}

	pub(crate) fn keep_dictionary_ids(mut self) -> Self {
		self.stored.keep_dictionary_ids();
		self
	}

	pub(crate) fn exhausted(mut self) -> Self {
		self.exhausted = true;
		self
	}

	pub(crate) fn within(mut self, span: PartitionSpan) -> Self {
		self.span = Some(span);
		self
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::view::range_open")]
	fn open_range<'rx, 'tx>(
		rx: &'rx mut Transaction<'tx>,
		range: TaggedKeyBoundRange,
		batch_size: u64,
		oldest_first: bool,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + 'rx>, ValueError>
	{
		if oldest_first {
			return rx.range_rev(range, RangeScope::All, batch_size as usize);
		}
		rx.range(range, RangeScope::All, batch_size as usize)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::view::drain")]
	fn drain_batch(
		&self,
		stream: &mut dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>>,
		batch_size: u64,
	) -> Result<DrainedBatch, ValueError> {
		let mut batch = Vec::new();
		let mut row_numbers = Vec::new();
		let mut new_last_key = None;
		let mut drained = false;

		for _ in 0..batch_size {
			match stream.next() {
				Some(Ok(multi)) => {
					let row = if self.series {
						if self.partitioned {
							match &multi.key {
								TaggedKey::PartitionedSeriesRow(key) => (
									RowNumber(key.sequence),
									Some(key.partition.clone()),
								),
								_ => continue,
							}
						} else {
							match &multi.key {
								TaggedKey::SeriesRow(key) => {
									(RowNumber(key.sequence), None)
								}
								_ => continue,
							}
						}
					} else if self.sorted {
						let row = if self.partitioned {
							match &multi.key {
								TaggedKey::PartitionedSortedViewRow(key) => {
									Some((key.row.0, Some(key.partition.clone())))
								}
								_ => None,
							}
						} else {
							match &multi.key {
								TaggedKey::SortedViewRow(key) => {
									Some((key.row.0, None))
								}
								_ => None,
							}
						};
						match row {
							Some(row) => row,
							None => continue,
						}
					} else if let TaggedKey::Row(key) = &multi.key {
						(key.row, None)
					} else {
						continue;
					};
					batch.push(multi.bytes);
					row_numbers.push(row);
					new_last_key = Some(multi.key);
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

	#[instrument(level = "trace", skip_all, name = "volcano::scan::view::drain_partitioned")]
	fn drain_batch_partitioned(
		stream: &mut dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>>,
		batch_size: u64,
	) -> Result<DrainedPartitionedBatch, ValueError> {
		let mut batch = Vec::new();
		let mut row_numbers = Vec::new();
		let mut new_last_key = None;
		let mut drained = false;

		for _ in 0..batch_size {
			match stream.next() {
				Some(Ok(multi)) => {
					batch.push(multi.bytes);
					row_numbers.push((multi.key.row(), Some(multi.key.partition())));
					new_last_key = Some(multi.key);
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
}

impl QueryNode for ViewScanNode {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(name = "volcano::scan::view::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		while self.needs_batch() {
			self.fetch(rx)?;
		}
		let row = self.ready.pop_front();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("ViewScanNode", scan_detail(self.view.fully_qualified_name(), self.span.as_ref()))
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

impl ViewScanNode {
	#[instrument(name = "volcano::scan::view::fetch", level = "trace", skip_all)]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let (batch_rows, row_numbers, next_resume, drained) = self.scan(rx)?;

		if drained || batch_rows.is_empty() {
			self.finish();
		}
		if batch_rows.is_empty() {
			return Ok(());
		}

		self.resume = next_resume;

		let fetched = self.stamp_rows(batch_rows, row_numbers)?;
		self.store_rows(rx, fetched)
	}

	fn scan(&mut self, rx: &mut Transaction<'_>) -> Result<ScannedBatch, ValueError> {
		match &self.resume {
			Resume::Partitioned(_) if self.oldest_first => self.scan_merged_rows(rx),
			Resume::Partitioned(last) => {
				let last = last.clone();
				self.scan_partition(rx, last)
			}
			Resume::Key(_) if self.oldest_first && self.series && self.partitioned => {
				self.scan_merged_series(rx)
			}
			Resume::Key(_) => self.scan_keys(rx),
		}
	}

	fn scan_merged_rows(&mut self, rx: &mut Transaction<'_>) -> Result<ScannedBatch, ValueError> {
		let rows = self.merge_rows(rx, MergeLayout::Row)?;
		let rows = rows.into_iter();
		let mut rows = rows.map(storage_partitioned_row);
		let drained = Self::drain_batch_partitioned(&mut rows, self.context.batch_size)?;
		let scanned = resume_partitioned(drained);
		Ok(scanned)
	}

	fn scan_partition(
		&self,
		rx: &mut Transaction<'_>,
		last: Option<StoragePartitionedRowKey>,
	) -> Result<ScannedBatch, ValueError> {
		let storage = self.storage();
		let batch_size = self.batch_size();
		let (start, end) = partitioned_bounds(self.partition.clone(), self.span.as_ref(), last);
		let mut stream = rx.range_partitioned_row(storage, start, end, RangeScope::All, batch_size)?;
		let drained = Self::drain_batch_partitioned(&mut stream, self.context.batch_size)?;
		let scanned = resume_partitioned(drained);
		Ok(scanned)
	}

	fn scan_merged_series(&mut self, rx: &mut Transaction<'_>) -> Result<ScannedBatch, ValueError> {
		let rows = self.merge_rows(rx, MergeLayout::Series)?;
		let rows = rows.into_iter();
		let mut rows = rows.map(Ok);
		let drained = self.drain_batch(&mut rows, self.context.batch_size)?;
		let scanned = resume_keyed(drained);
		Ok(scanned)
	}

	fn scan_keys(&self, rx: &mut Transaction<'_>) -> Result<ScannedBatch, ValueError> {
		let range = self.next_range();
		let batch_size = self.context.batch_size;
		let mut stream = Self::open_range(rx, range, batch_size, self.oldest_first)?;
		let drained = self.drain_batch(&mut stream, batch_size)?;
		let scanned = resume_keyed(drained);
		Ok(scanned)
	}

	fn storage(&self) -> StorageId {
		self.view.def().storage_id()
	}

	fn batch_size(&self) -> usize {
		self.context.batch_size as usize
	}

	fn merge_rows(
		&mut self,
		rx: &mut Transaction<'_>,
		layout: MergeLayout,
	) -> Result<Vec<MultiVersionRow<TaggedKey>>, ValueError> {
		let storage = self.view.def().storage_id();
		let partition = self.partition.clone();
		let merge = self.merge.get_or_insert_with(|| {
			PartitionMerge::new(
				layout,
				storage,
				partition.map(|partition| match layout {
					MergeLayout::Row => PartitionedRowKey::partition_range(storage, partition),
					MergeLayout::Series => {
						PartitionedSeriesRowKeyRange::partition_range(storage, partition)
					}
				}),
			)
		});
		merge.next(rx, self.context.batch_size)
	}

	fn next_range(&self) -> TaggedKeyBoundRange {
		let storage = self.view.def().storage_id();
		let last = match &self.resume {
			Resume::Key(last) => last.as_ref(),
			Resume::Partitioned(_) => None,
		};
		let after = if self.oldest_first {
			None
		} else {
			last
		};
		let range = match (self.series, self.partitioned, self.partition.clone()) {
			(true, true, Some(partition)) => {
				PartitionedSeriesRowKeyRange::partition_scan_range(storage, partition, after)
			}
			(true, true, None) => match &self.span {
				Some(span) => PartitionedSeriesRowKeyRange::span_scan_range(storage, span, after),
				None => PartitionedSeriesRowKeyRange::full_scan_range(storage, after),
			},
			(true, false, _) => SeriesRowKeyRange::scan_range(storage, false, None, None, None, after),
			(false, true, Some(partition)) if self.sorted => {
				PartitionedSortedViewRowKey::partition_scan_range(storage, partition, after)
			}
			(false, true, None) if self.sorted => match &self.span {
				Some(span) => PartitionedSortedViewRowKey::span_scan_range(storage, span, after),
				None => PartitionedSortedViewRowKey::scan_range(storage, after),
			},
			(false, false, _) if self.sorted => SortedViewRowKey::scan_range(storage, after),
			(false, false, _) => RowKeyRange::scan_range(storage, after),
			(false, true, _) => {
				unreachable!("unsorted partitioned view rows resume through Resume::Partitioned")
			}
		};
		if self.oldest_first {
			range.resume_before(last)
		} else {
			range
		}
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.exhausted
	}

	fn finish(&mut self) {
		self.exhausted = true;
	}

	fn stamp_rows(
		&self,
		rows: Vec<EncodedBytes>,
		row_numbers: Vec<(RowNumber, Option<Partition>)>,
	) -> Result<Vec<Fetched>, ValueError> {
		let mut fetched = Vec::with_capacity(rows.len());
		for (bytes, (row_number, partition)) in rows.into_iter().zip(row_numbers) {
			fetched.push(Fetched {
				bytes,
				row_number,
				stamps: system_stamps(&self.system_columns, row_number, partition, None)?,
			});
		}
		Ok(fetched)
	}

	fn store_rows(&mut self, rx: &mut Transaction<'_>, fetched: Vec<Fetched>) -> Result<(), ValueError> {
		self.ready = self.stored.rows(rx, &self.context, fetched)?;
		Ok(())
	}
}
