// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, ops::Bound, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, view::Row};
use reifydb_core::{
	interface::{catalog::view::ViewStorageKind, resolved::view::ResolvedView, store::MultiVersionRow},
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
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::{
	guard_view_read,
	merge::{MergeLayout, PartitionMerge},
	source_system_columns, storage_partitioned_row,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::{
	layout::RowLayout,
	query::{QueryContext, QueryNode},
};

type DrainedBatch = (Vec<EncodedBytes>, Vec<RowNumber>, Option<TaggedKey>, bool);

type DrainedPartitionedBatch = (Vec<EncodedBytes>, Vec<RowNumber>, Option<StoragePartitionedRowKey>, bool);

enum Resume {
	Key(Option<TaggedKey>),
	Partitioned(Option<StoragePartitionedRowKey>),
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
		let system_columns = source_system_columns(false, true, false, false);
		let dictionaries = find_dictionaries(view.columns(), &context, rx)?;
		let mut entries = stored_entries(view.columns(), 0, stored_reads(view.columns(), dictionaries))?;
		entries.extend(system_entries(&system_columns));
		let stored = StoredRows::new(format!("view {}", view.def().name()), entries)?;
		let series = view.def().storage_kind() == ViewStorageKind::Series;
		let sorted = !view.def().sort().is_empty() && view.def().storage_kind() == ViewStorageKind::Table;
		let partitioned =
			!view.def().partition_by().is_empty() && view.def().storage_kind() != ViewStorageKind::Queue;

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
								TaggedKey::PartitionedSeriesRow(key) => {
									RowNumber(key.sequence)
								}
								_ => continue,
							}
						} else {
							match &multi.key {
								TaggedKey::SeriesRow(key) => RowNumber(key.sequence),
								_ => continue,
							}
						}
					} else if self.sorted {
						let row = if self.partitioned {
							match &multi.key {
								TaggedKey::PartitionedSortedViewRow(key) => {
									Some(key.row.0)
								}
								_ => None,
							}
						} else {
							match &multi.key {
								TaggedKey::SortedViewRow(key) => Some(key.row.0),
								_ => None,
							}
						};
						match row {
							Some(row) => row,
							None => continue,
						}
					} else if let TaggedKey::Row(key) = &multi.key {
						key.row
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
					row_numbers.push(multi.key.row());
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

impl ViewScanNode {
	#[instrument(name = "volcano::scan::view::fetch", level = "trace", skip_all)]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let batch_size = self.context.batch_size;
		let storage = self.view.def().storage_id();

		let (batch_rows, row_numbers, next_resume, drained) = match &self.resume {
			Resume::Partitioned(last) => {
				let last = *last;
				let (batch, row_numbers, new_last_key, drained) = if self.oldest_first {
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
					Self::drain_batch_partitioned(
						&mut rows.into_iter().map(storage_partitioned_row),
						batch_size,
					)?
				} else {
					let (start, end) = partitioned_bounds(self.partition, last);
					let mut stream = rx.range_partitioned_row(
						storage,
						start,
						end,
						RangeScope::All,
						batch_size as usize,
					)?;
					Self::drain_batch_partitioned(&mut stream, batch_size)?
				};
				(batch, row_numbers, Resume::Partitioned(new_last_key), drained)
			}
			Resume::Key(last) if self.oldest_first && self.series && self.partitioned => {
				let partition = self.partition;
				let merge = self.merge.get_or_insert_with(|| {
					PartitionMerge::new(
						MergeLayout::Series,
						storage,
						partition.map(|partition| {
							PartitionedSeriesRowKeyRange::partition_range(
								storage, partition,
							)
						}),
					)
				});
				let rows = merge.next(rx, batch_size)?;
				let (batch, row_numbers, new_last_key, drained) =
					self.drain_batch(&mut rows.into_iter().map(Ok), batch_size)?;
				(batch, row_numbers, Resume::Key(new_last_key), drained)
			}
			Resume::Key(last) => {
				let after = if self.oldest_first {
					None
				} else {
					last.as_ref()
				};
				let range = match (self.series, self.partitioned, self.partition) {
					(true, true, Some(partition)) => {
						PartitionedSeriesRowKeyRange::partition_scan_range(
							storage, partition, after,
						)
					}
					(true, true, None) => {
						PartitionedSeriesRowKeyRange::full_scan_range(storage, after)
					}
					(true, false, _) => {
						SeriesRowKeyRange::scan_range(storage, false, None, None, None, after)
					}
					(false, true, Some(partition)) if self.sorted => {
						PartitionedSortedViewRowKey::partition_scan_range(
							storage, partition, after,
						)
					}
					(false, true, None) if self.sorted => {
						PartitionedSortedViewRowKey::scan_range(storage, after)
					}
					(false, false, _) if self.sorted => {
						SortedViewRowKey::scan_range(storage, after)
					}
					(false, false, _) => RowKeyRange::scan_range(storage, after),
					(false, true, _) => unreachable!(
						"unsorted partitioned view rows resume through Resume::Partitioned"
					),
				};
				let range = if self.oldest_first {
					range.resume_before(last.as_ref())
				} else {
					range
				};

				let (batch, row_numbers, new_last_key, drained) = {
					let mut stream = Self::open_range(rx, range, batch_size, self.oldest_first)?;
					self.drain_batch(&mut stream, batch_size)?
				};
				(batch, row_numbers, Resume::Key(new_last_key), drained)
			}
		};

		if drained || batch_rows.is_empty() {
			self.exhausted = true;
		}
		if batch_rows.is_empty() {
			return Ok(());
		}

		self.resume = next_resume;

		let mut fetched = Vec::with_capacity(batch_rows.len());
		for (bytes, row_number) in batch_rows.into_iter().zip(row_numbers) {
			fetched.push(Fetched {
				bytes,
				row_number,
				stamps: system_stamps(&self.system_columns, row_number, None, None)?,
			});
		}
		self.ready = self.stored.rows(rx, &self.context, fetched)?;
		Ok(())
	}
}
