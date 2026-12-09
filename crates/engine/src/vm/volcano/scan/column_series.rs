// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::VecDeque, sync::Arc};

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{
	common::TimeSource,
	error::diagnostic::{internal::internal, query::no_column_block},
	interface::{
		catalog::{
			column_block::{ColumnBlock, ColumnBlockSource},
			object::ObjectId,
			series::Series,
		},
		resolved::buffer::ResolvedSeries,
	},
	key::{any::TaggedKey, partition::PartitionKey},
};
use reifydb_store_column::store::ColumnStore;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, value_type::ValueType},
};
use smallvec::SmallVec;

use crate::vm::volcano::{
	query::{QueryContext, QueryNode},
	scan::{
		column_block_sequence::BlockSequenceReader,
		column_decode::BlockDecoder,
		column_prune::prune_series_blocks,
		series::series_entries,
		source_system_columns,
		stored::overlay_layout,
	},
};

enum ScanState {
	Unopened,
	Reading(Box<BlockSequenceReader>),
	Done,
}

pub struct ColumnSeriesScanNode {
	series: ResolvedSeries,
	key_range_start: Option<u64>,
	key_range_end: Option<u64>,
	variant_tag: Option<u8>,
	partition: Option<Partition>,
	context: Arc<QueryContext>,
	layout: RowLayout,
	key_slot: RowSlot,
	tag_slot: Option<RowSlot>,
	ready: VecDeque<Row>,
	state: ScanState,
}

impl ColumnSeriesScanNode {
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
			source_system_columns(!def.partition_by.is_empty(), def.time != TimeSource::None, true, false);
		let layout =
			overlay_layout(series_entries(def, &system_columns)?, format!("column series {}", def.name))?;
		let key_slot = layout_slot(&layout, def.key.column(), &def.name)?;
		let tag_slot = match variant_tag {
			Some(_) => Some(layout_slot(&layout, "tag", &def.name)?),
			None => None,
		};
		Ok(Self {
			series,
			key_range_start,
			key_range_end,
			variant_tag,
			partition,
			context,
			layout,
			key_slot,
			tag_slot,
			ready: VecDeque::new(),
			state: ScanState::Unopened,
		})
	}

	fn series_reads_as_empty(&self, rx: &mut Transaction<'_>, def: &Series) -> Result<bool, ValueError> {
		let catalog = &self.context.services.catalog;
		let partitions = match self.partition {
			Some(partition) => vec![partition],
			None if def.partition_by.is_empty() => vec![Partition::default()],
			None => self.registered_partitions(rx, def)?,
		};
		let found = catalog.find_series_metadata(rx, def.id, &partitions)?;
		Ok(!found.iter().flatten().any(|metadata| metadata.row_count > 0))
	}

	fn registered_partitions(&self, rx: &mut Transaction<'_>, def: &Series) -> Result<Vec<Partition>, ValueError> {
		let mut partitions = Vec::new();
		let stream = rx.range(PartitionKey::full_scan(ObjectId::Series(def.id)), RangeScope::All, 1024)?;
		for entry in stream {
			if let TaggedKey::Partition(key) = entry?.key {
				partitions.push(key.partition);
			}
		}
		Ok(partitions)
	}

	fn open(&self, rx: &mut Transaction<'_>) -> Result<ScanState, ValueError> {
		let services = &self.context.services;
		let name = self.series.fully_qualified_name();
		let def = self.series.def();

		let blocks = match self.partition {
			Some(partition) => {
				services.catalog.list_column_blocks_for_series_partition(rx, def.id, partition)?
			}
			None => services.catalog.list_column_blocks_for_series(rx, def.id)?,
		};

		let blocks_were_empty = blocks.is_empty();

		let mut pruned = prune_series_blocks(blocks, self.key_range_start, self.key_range_end);
		if blocks_were_empty && self.series_reads_as_empty(rx, def)? {
			return Ok(ScanState::Done);
		}

		if pruned.is_empty() && !blocks_were_empty {
			return Ok(ScanState::Done);
		}

		if pruned.is_empty() {
			return Err(ValueError(Box::new(no_column_block(self.series.identifier().clone(), &name))));
		}
		pruned.sort_by_key(|b| Reverse(bucket_order(b)));

		let store = services.ioc.try_resolve::<Arc<ColumnStore>>().ok_or_else(|| {
			ValueError(Box::new(internal(format!(
				"column store is not registered, cannot read series {}",
				name
			))))
		})?;

		Ok(ScanState::Reading(Box::new(
			BlockSequenceReader::new(Arc::clone(&store), pruned, self.context.batch_size as usize)
				.with_decoder(Some(BlockDecoder::new(services.block_encodings.clone()))),
		)))
	}

	fn admits(&self, row: &Row) -> Result<bool, ValueError> {
		if let (Some(tag), Some(slot)) = (self.variant_tag, self.tag_slot)
			&& row.u8(slot) != Some(tag)
		{
			return Ok(false);
		}
		if self.key_range_start.is_none() && self.key_range_end.is_none() {
			return Ok(true);
		}
		let def = self.series.def();
		let value = row.value(self.key_slot);
		let Some(key) = def.key_to_u64(value.clone()) else {
			return Err(ValueError(Box::new(internal(format!(
				"series {} holds key {} in a column block, which has no u64 key",
				def.name, value
			)))));
		};
		Ok(self.key_range_start.is_none_or(|start| key >= start) && self.key_range_end.is_none_or(|end| key < end))
	}
}

fn layout_slot(layout: &RowLayout, column: &str, series: &str) -> Result<RowSlot, ValueError> {
	let position = layout.position(column).ok_or_else(|| {
		ValueError(Box::new(internal(format!("column series {series} has no column {column} in its layout"))))
	})?;
	Ok(layout.columns()[position].slot)
}

fn project(layout: &RowLayout, block: &RowLayout, rows: Vec<Row>, source: &str) -> Result<Vec<Row>, ValueError> {
	let mut picks = Vec::with_capacity(layout.columns().len());
	for column in layout.columns() {
		let Some(position) = block.position(&column.name) else {
			return Err(ValueError(Box::new(internal(format!("{} gave no column {}", source, column.name)))));
		};
		let expected = column.field_type.value_type.as_ref().map(ValueType::inner_type);
		let given = block.columns()[position].field_type.value_type.as_ref().map(ValueType::inner_type);
		let untyped_fits = given.is_none()
			&& (rows.is_empty() || matches!(column.field_type.value_type, Some(ValueType::Option(_))));
		if expected != given && !untyped_fits {
			return Err(ValueError(Box::new(internal(format!(
				"{} gave column {} as {:?}, expected {:?}",
				source, column.name, given, expected
			)))));
		}
		picks.push(position);
	}
	if block.columns().len() != picks.len() {
		return Err(ValueError(Box::new(internal(format!(
			"{} gave {} columns, expected {}",
			source,
			block.columns().len(),
			picks.len()
		)))));
	}
	if picks.iter().enumerate().all(|(index, position)| index == *position) {
		return Ok(rows);
	}
	Ok(rows.into_iter()
		.map(|row| Row::new(SmallVec::new(), picks.iter().map(|position| row.overlay()[*position].clone()).collect()))
		.collect())
}

fn bucket_order(block: &ColumnBlock) -> (u64, Option<Partition>) {
	let ColumnBlockSource::Series {
		start,
		partition,
		..
	} = block.source;
	(start, partition)
}

impl QueryNode for ColumnSeriesScanNode {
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
				Some((block, rows)) => {
					let rows = project(
						&self.layout,
						&block,
						rows,
						&format!("a column block of series {}", self.series.def().name),
					)?;
					let mut ready = VecDeque::with_capacity(rows.len());
					for row in rows {
						if self.admits(&row)? {
							ready.push_back(row);
						}
					}
					self.ready = ready;
				}
				None => self.state = ScanState::Done,
			}
		}
	}
}
