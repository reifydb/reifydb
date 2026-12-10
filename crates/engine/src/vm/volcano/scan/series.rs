// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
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
		partition::Partition,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use super::{
	merge::{MergeLayout, PartitionMerge},
	source_system_columns,
	stored::{Fetched, ScanEntry, StoredRead, StoredRows, stored_entries, system_entries, system_stamps},
};
use crate::vm::volcano::query::{QueryContext, QueryNode};

pub(crate) fn series_entries(def: &Series, system_columns: &[SystemColumn]) -> Result<Vec<ScanEntry>, ValueError> {
	let mut entries = vec![ScanEntry::Stamp(
		def.key.column().to_string(),
		FieldType {
			value_type: Some(def.key_column_type().unwrap_or(ValueType::Uint64)),
			..FieldType::default()
		},
	)];
	if let Some(sumtype) = def.tag {
		entries.push(ScanEntry::Stamp(
			"tag".to_string(),
			FieldType {
				value_type: Some(ValueType::Uint8),
				sumtype: Some(sumtype),
				..FieldType::default()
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

pub struct SeriesScanNode {
	pub(crate) series: ResolvedSeries,
	pub(crate) key_range_start: Option<u64>,
	pub(crate) key_range_end: Option<u64>,
	pub(crate) variant_tag: Option<u8>,
	pub(crate) partition: Option<Partition>,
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
		let system_columns =
			source_system_columns(!def.partition_by.is_empty(), def.time != TimeSource::None, false, false);
		let entries = series_entries(def, &system_columns)?;
		let stored = StoredRows::new(format!("series {}", def.name), entries)?;
		let exhausted = matches!((key_range_start, key_range_end), (Some(start), Some(end)) if start >= end);

		Ok(Self {
			series,
			key_range_start,
			key_range_end,
			variant_tag,
			partition,
			context,
			stored,
			ready: VecDeque::new(),
			last_key: None,
			exhausted,
			system_columns,
			oldest_first: false,
			merge: None,
		})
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
	) -> Result<(Vec<Fetched>, Vec<TaggedKey>, Option<TaggedKey>), ValueError> {
		let mut fetched = Vec::new();
		let mut keys = Vec::new();
		let mut last_key = None;

		for entry in stream {
			let entry = entry?;

			let decoded: Option<(u64, u64, Option<u8>, Option<Partition>)> = if partitioned {
				match &entry.key {
					TaggedKey::PartitionedSeriesRow(pk) => {
						Some((pk.key, pk.sequence, pk.variant_tag, Some(pk.partition)))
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
				fetched.push(self.fetched(entry.bytes, key_val, sequence, variant_tag, partition)?);
				keys.push(entry.key.clone());

				last_key = Some(entry.key.clone());
				if fetched.len() >= batch_size as usize {
					break;
				}
			}
		}

		Ok((fetched, keys, last_key))
	}

	pub(crate) fn fetched(
		&self,
		bytes: EncodedBytes,
		key: u64,
		sequence: u64,
		variant_tag: Option<u8>,
		partition: Option<Partition>,
	) -> Result<Fetched, ValueError> {
		let series = self.series.def();
		let row_number = RowNumber(sequence);
		let mut stamps = system_stamps(&self.system_columns, row_number, partition, None)?;
		let mut leading = vec![series.key_from_u64(key)];
		if series.tag.is_some() {
			leading.push(Value::Uint8(variant_tag.unwrap_or(0)));
		}
		stamps.insert_many(0, leading);
		Ok(Fetched {
			bytes,
			row_number,
			stamps,
		})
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
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.next_keyed(rx)?.map(|(_, row)| row))
	}
}

impl SeriesScanNode {
	pub(crate) fn next_keyed<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
	) -> Result<Option<(TaggedKey, Row)>, ValueError> {
		loop {
			if let Some(keyed) = self.ready.pop_front() {
				return Ok(Some(keyed));
			}
			if self.exhausted {
				return Ok(None);
			}
			self.fetch(rx)?;
		}
	}

	#[instrument(name = "volcano::scan::series::fetch", level = "trace", skip_all)]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let batch_size = self.context.batch_size;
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
			match self.partition {
				Some(partition) => PartitionedSeriesRowKeyRange::scan_range(
					storage,
					partition,
					has_tag,
					self.variant_tag,
					self.key_range_start,
					self.key_range_end,
					after,
				),
				None => PartitionedSeriesRowKeyRange::full_scan_range(storage, after),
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
		let range = if self.oldest_first {
			range.resume_before(self.last_key.as_ref())
		} else {
			range
		};

		let (fetched, keys, last_key) = if self.oldest_first && partitioned {
			let fixed = self.partition.map(|_| range);
			let merge = self
				.merge
				.get_or_insert_with(|| PartitionMerge::new(MergeLayout::Series, storage, fixed));
			let rows = merge.next(rx, batch_size)?;
			self.drain_batch(&mut rows.into_iter().map(Ok), batch_size, partitioned)?
		} else {
			let mut stream = Self::open_range(rx, range, RangeScope::All, batch_size, self.oldest_first)?;
			self.drain_batch(&mut stream, batch_size, partitioned)?
		};

		if fetched.is_empty() {
			self.exhausted = true;
			return Ok(());
		}

		self.last_key = last_key;
		let rows = self.rows_of(rx, fetched)?;
		self.ready = keys.into_iter().zip(rows).collect();
		Ok(())
	}
}
