// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
#[cfg(feature = "column")]
use reifydb_core::value::stats::ColumnBound;
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{series::Series, storage::StorageId},
		resolved::buffer::ResolvedSeries,
		store::MultiVersionRow,
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		partition::{Partition, PartitionSpan},
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use super::{
	merge::{MergeLayout, PartitionMerge},
	scan_detail, source_system_columns,
	stored::{Fetched, ScanEntry, StoredRead, StoredRows, stored_entries, system_entries, system_stamps},
};
use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

pub(crate) fn series_entries(def: &Series, system_columns: &[SystemColumn]) -> Result<Vec<ScanEntry>, ValueError> {
	let mut entries = vec![ScanEntry::Stamp(
		def.key.column().to_string(),
		FieldType::from(def.key_column_type().unwrap_or(ValueType::Uint64)),
	)];
	if let Some(sumtype) = def.tag {
		entries.push(ScanEntry::Stamp(
			"tag".to_string(),
			FieldType {
				value_type: ValueType::Uint8,
				optional: false,
				bytes_max: None,
				dictionary_id: None,
				sumtype: Some(sumtype),
			},
		));
	}
	let data: Vec<_> = def.data_columns().cloned().collect();
	let reads = data.iter().map(|column| match column.dictionary_id {
		Some(id) => StoredRead::Decode(id, None),
		None => StoredRead::Plain,
	});
	entries.extend(stored_entries(&data, 1, reads)?);
	entries.extend(system_entries(system_columns));
	Ok(entries)
}

fn series_system_columns(def: &Series) -> Vec<SystemColumn> {
	source_system_columns(!def.partition_by.is_empty(), def.time != TimeSource::None, false, false)
}

fn bind_stored_rows(def: &Series, system_columns: &[SystemColumn]) -> Result<StoredRows, ValueError> {
	let entries = series_entries(def, system_columns)?;
	let source = format!("series {}", def.name);
	StoredRows::new(source, entries)
}

type DrainedSeries = (Vec<Fetched>, Vec<TaggedKey>, Option<TaggedKey>);

struct SeriesPosition {
	key: u64,
	sequence: u64,
	variant_tag: Option<u8>,
	partition: Option<Partition>,
}

struct SeriesStamper<'a> {
	series: &'a Series,
	system_columns: &'a [SystemColumn],
}

impl SeriesStamper<'_> {
	fn stamp(&self, bytes: EncodedBytes, position: SeriesPosition) -> Result<Fetched, ValueError> {
		let row_number = RowNumber(position.sequence);
		let mut stamps = system_stamps(self.system_columns, row_number, position.partition, None)?;
		let mut leading = vec![self.series.key_from_u64(position.key)];
		if self.series.tag.is_some() {
			leading.push(Value::Uint8(position.variant_tag.unwrap_or(0)));
		}
		stamps.insert_many(0, leading);
		Ok(Fetched {
			bytes,
			row_number,
			stamps,
		})
	}
}

pub struct SeriesScanNode {
	pub(crate) series: ResolvedSeries,
	pub(crate) key_range_start: Option<u64>,
	pub(crate) key_range_end: Option<u64>,
	pub(crate) variant_tag: Option<u8>,
	pub(crate) partition: Option<Partition>,
	pub(crate) span: Option<PartitionSpan>,
	#[cfg(feature = "column")]
	pub(crate) bounds: Vec<ColumnBound>,
	pub(crate) context: Arc<QueryContext>,
	stored: StoredRows,
	ready: VecDeque<(TaggedKey, Row)>,
	last_key: Option<TaggedKey>,
	pub(crate) exhausted: bool,
	system_columns: Vec<SystemColumn>,
	pub(crate) oldest_first: bool,
	merge: Option<PartitionMerge>,
}

impl SeriesScanNode {
	pub fn new(
		series: ResolvedSeries,
		key_range_start: Option<u64>,
		key_range_end: Option<u64>,
		variant_tag: Option<u8>,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let def = series.def();
		let system_columns = series_system_columns(def);
		let stored = bind_stored_rows(def, &system_columns)?;
		let exhausted = matches!((key_range_start, key_range_end), (Some(start), Some(end)) if start >= end);
		let ready = VecDeque::new();

		let node = Self {
			series,
			key_range_start,
			key_range_end,
			variant_tag,
			partition,
			span: None,
			#[cfg(feature = "column")]
			bounds: Vec::new(),
			context,
			stored,
			ready,
			last_key: None,
			exhausted,
			system_columns,
			oldest_first: false,
			merge: None,
		};
		Ok(node)
	}

	pub(crate) fn oldest_first(mut self) -> Self {
		self.oldest_first = true;
		self
	}

	pub fn keep_dictionary_ids(mut self) -> Self {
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

	#[cfg(feature = "column")]
	pub(crate) fn with_bounds(mut self, bounds: Vec<ColumnBound>) -> Self {
		self.bounds = bounds;
		self
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::series::range_open")]
	fn open_range<'rx, 'tx>(
		rx: &'rx mut Transaction<'tx>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: u64,
		oldest_first: bool,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + 'rx>, ValueError>
	{
		if oldest_first {
			return rx.range_rev(range, scope, batch_size as usize);
		}
		rx.range(range, scope, batch_size as usize)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::series::drain")]
	fn drain_batch(
		&self,
		stream: &mut dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>>,
		batch_size: u64,
		partitioned: bool,
	) -> Result<DrainedSeries, ValueError> {
		let stamper = SeriesStamper {
			series: self.series.def(),
			system_columns: &self.system_columns,
		};
		let mut fetched = Vec::new();
		let mut keys = Vec::new();
		let mut last_key = None;

		for entry in stream {
			let entry = entry?;

			let decoded: Option<(u64, u64, Option<u8>, Option<Partition>)> = if partitioned {
				match &entry.key {
					TaggedKey::PartitionedSeriesRow(pk) => {
						Some((pk.key, pk.sequence, pk.variant_tag, Some(pk.partition.clone())))
					}
					_ => None,
				}
			} else {
				match &entry.key {
					TaggedKey::SeriesRow(k) => Some((k.key, k.sequence, k.variant_tag, None)),
					_ => None,
				}
			};

			if let Some((key_val, sequence, variant_tag, partition)) = decoded {
				if self.variant_tag.is_some() && variant_tag != self.variant_tag {
					continue;
				}
				let position = SeriesPosition {
					key: key_val,
					sequence,
					variant_tag,
					partition,
				};
				fetched.push(stamper.stamp(entry.bytes, position)?);
				keys.push(entry.key.clone());

				last_key = Some(entry.key.clone());
				if fetched.len() >= batch_size as usize {
					break;
				}
			}
		}

		Ok((fetched, keys, last_key))
	}

	#[cfg(feature = "column")]
	pub(crate) fn fetched(
		&self,
		bytes: EncodedBytes,
		key: u64,
		sequence: u64,
		variant_tag: Option<u8>,
		partition: Option<Partition>,
	) -> Result<Fetched, ValueError> {
		let stamper = SeriesStamper {
			series: self.series.def(),
			system_columns: &self.system_columns,
		};
		let position = SeriesPosition {
			key,
			sequence,
			variant_tag,
			partition,
		};
		stamper.stamp(bytes, position)
	}

	pub(crate) fn rows_of<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		fetched: Vec<Fetched>,
	) -> Result<VecDeque<Row>, ValueError> {
		self.stored.rows(rx, &self.context, fetched)
	}
}

impl QueryNode for SeriesScanNode {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(name = "volcano::scan::series::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let keyed = self.next_keyed(rx)?;
		let row = keyed.map(drop_key);
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("SeriesScanNode", scan_detail(self.series.fully_qualified_name(), self.span.as_ref()))
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

fn drop_key((_, row): (TaggedKey, Row)) -> Row {
	row
}

impl SeriesScanNode {
	pub(crate) fn next_keyed<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
	) -> Result<Option<(TaggedKey, Row)>, ValueError> {
		while self.needs_batch() {
			self.fetch(rx)?;
		}
		let keyed = self.ready.pop_front();
		Ok(keyed)
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.exhausted
	}

	#[instrument(name = "volcano::scan::series::fetch", level = "trace", skip_all)]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let range = self.next_range();
		let (fetched, keys, last_key) = self.scan(rx, range)?;
		if fetched.is_empty() {
			return self.finish();
		}

		self.last_key = last_key;
		let rows = self.rows_of(rx, fetched)?;
		self.store_rows(keys, rows);
		Ok(())
	}

	fn finish(&mut self) -> Result<(), ValueError> {
		self.exhausted = true;
		Ok(())
	}

	fn store_rows(&mut self, keys: Vec<TaggedKey>, rows: VecDeque<Row>) {
		self.ready = keys.into_iter().zip(rows).collect();
	}

	fn is_partitioned(&self) -> bool {
		!self.series.def().partition_by.is_empty()
	}

	fn next_range(&self) -> TaggedKeyBoundRange {
		let series = self.series.def();
		let has_tag = series.tag.is_some();
		let partitioned = !series.partition_by.is_empty();
		let storage = StorageId::series(series.id);
		let after = if self.oldest_first {
			None
		} else {
			self.last_key.as_ref()
		};
		let range = if partitioned {
			match self.partition.clone() {
				Some(partition) => PartitionedSeriesRowKeyRange::scan_range(
					storage,
					partition,
					has_tag,
					self.variant_tag,
					self.key_range_start,
					self.key_range_end,
					after,
				),
				None => match &self.span {
					Some(span) => {
						PartitionedSeriesRowKeyRange::span_scan_range(storage, span, after)
					}
					None => PartitionedSeriesRowKeyRange::full_scan_range(storage, after),
				},
			}
		} else {
			SeriesRowKeyRange::scan_range(
				storage,
				has_tag,
				self.variant_tag,
				self.key_range_start,
				self.key_range_end,
				after,
			)
		};
		if self.oldest_first {
			range.resume_before(self.last_key.as_ref())
		} else {
			range
		}
	}

	fn scan(&mut self, rx: &mut Transaction<'_>, range: TaggedKeyBoundRange) -> Result<DrainedSeries, ValueError> {
		if self.oldest_first && self.is_partitioned() {
			return self.scan_merged(rx, range);
		}
		let batch_size = self.context.batch_size;
		let partitioned = self.is_partitioned();
		let mut stream = Self::open_range(rx, range, RangeScope::All, batch_size, self.oldest_first)?;
		self.drain_batch(&mut stream, batch_size, partitioned)
	}

	fn scan_merged(
		&mut self,
		rx: &mut Transaction<'_>,
		range: TaggedKeyBoundRange,
	) -> Result<DrainedSeries, ValueError> {
		let rows = self.merge_rows(rx, range)?;
		let rows = rows.into_iter();
		let mut rows = rows.map(Ok);
		self.drain_batch(&mut rows, self.context.batch_size, true)
	}

	fn merge_rows(
		&mut self,
		rx: &mut Transaction<'_>,
		range: TaggedKeyBoundRange,
	) -> Result<Vec<MultiVersionRow<TaggedKey>>, ValueError> {
		let storage = StorageId::series(self.series.def().id);
		let fixed = self.partition.clone().map(|_| range);
		let merge = self.merge.get_or_insert_with(|| PartitionMerge::new(MergeLayout::Series, storage, fixed));
		merge.next(rx, self.context.batch_size)
	}
}
