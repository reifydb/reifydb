// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::RowLayout,
	shape::RowShape,
	view::{Row, RowSlot},
};
use reifydb_core::{
	common::TimeSource,
	error::diagnostic::internal::internal,
	interface::catalog::{column_block::ColumnBlock, series::Series, storage::StorageId},
	key::{
		any::TaggedKey,
		series::{SeriesRowKey, partitioned::PartitionedSeriesRowKey},
	},
};
use reifydb_store_column::{block::BlockData, reader::BlockReader, store::ColumnStore};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, system_columns::SystemColumn},
};

use crate::vm::{
	services::Services,
	volcano::scan::{column_block_sequence::load_block, column_decode::BlockDecoder},
};

pub(crate) struct SealedRow {
	pub(crate) key: TaggedKey,
	pub(crate) bytes: EncodedBytes,
	pub(crate) key_value: u64,
	pub(crate) sequence: u64,
	pub(crate) tag: Option<u8>,
	pub(crate) partition: Option<Partition>,
}

pub(crate) struct SealedSeriesRows {
	shape: RowShape,
	key: RowSlot,
	tag: Option<RowSlot>,
	data: Vec<RowSlot>,
	row_number: RowSlot,
	created_at: RowSlot,
	updated_at: RowSlot,
	time: Option<RowSlot>,
	partition: Option<RowSlot>,
}

impl SealedSeriesRows {
	pub(crate) fn new(
		def: &Series,
		block: &ColumnBlock,
		layout: &RowLayout,
		shape: RowShape,
	) -> Result<Self, ValueError> {
		let slot = |name: &str| -> Result<RowSlot, ValueError> {
			let position = layout.position(name).ok_or_else(|| {
				ValueError(Box::new(internal(format!(
					"column block {} of series {} has no column {}",
					block.id, def.name, name
				))))
			})?;
			Ok(layout.columns()[position].slot)
		};
		let key = slot(def.key.column())?;
		let tag = match def.tag {
			Some(_) => Some(slot("tag")?),
			None => None,
		};
		let data = def.data_columns().map(|column| slot(&column.name)).collect::<Result<Vec<_>, _>>()?;
		let row_number = slot(SystemColumn::RowNumbers.name())?;
		let created_at = slot(SystemColumn::CreatedAt.name())?;
		let updated_at = slot(SystemColumn::UpdatedAt.name())?;
		let time = match def.time {
			TimeSource::None => None,
			_ => Some(slot(SystemColumn::Time.name())?),
		};
		let partition = if def.partition_by.is_empty() {
			None
		} else {
			Some(slot(SystemColumn::Partitions.name())?)
		};
		Ok(Self {
			shape,
			key,
			tag,
			data,
			row_number,
			created_at,
			updated_at,
			time,
			partition,
		})
	}

	pub(crate) fn tag(&self, def: &Series, row: &Row) -> Result<Option<u8>, ValueError> {
		match self.tag {
			Some(slot) => required_tag(def, row, slot),
			None => Ok(None),
		}
	}

	pub(crate) fn key(&self, def: &Series, row: &Row) -> Result<u64, ValueError> {
		let value = row.value(self.key);
		let key = def.key_to_u64(value);
		required(key, &def.name, "key")
	}

	pub(crate) fn row(&self, def: &Series, row: &Row) -> Result<SealedRow, ValueError> {
		let tag = self.tag(def, row)?;
		let key = self.key(def, row)?;
		let sequence = self.sequence(def, row)?;
		let partition = self.partition(def, row)?;
		let bytes = self.encode_row(def, row)?;
		let position = SeriesPosition {
			tag,
			key,
			sequence,
			partition: partition.clone(),
		};
		let tagged = position.tagged_key(def);
		let sealed = SealedRow {
			key: tagged,
			bytes,
			key_value: key,
			sequence,
			tag,
			partition,
		};
		Ok(sealed)
	}

	fn sequence(&self, def: &Series, row: &Row) -> Result<u64, ValueError> {
		let row_number = row.u64(self.row_number);
		required(row_number, &def.name, "row number")
	}

	fn partition(&self, def: &Series, row: &Row) -> Result<Option<Partition>, ValueError> {
		match self.partition {
			Some(slot) => required_partition(def, row, slot),
			None => Ok(None),
		}
	}

	fn encode_row(&self, def: &Series, row: &Row) -> Result<EncodedBytes, ValueError> {
		let stamps = self.read_stamps(def, row)?;
		let bytes = self.build_row(row, stamps)?;
		Ok(bytes)
	}

	fn read_stamps(&self, def: &Series, row: &Row) -> Result<RowStamps, ValueError> {
		let created_at = required_stamp(def, row, self.created_at)?;
		let updated_at = required_stamp(def, row, self.updated_at)?;
		let time = self.read_time(def, row)?;
		let stamps = RowStamps {
			created_at,
			updated_at,
			time,
		};
		Ok(stamps)
	}

	fn read_time(&self, def: &Series, row: &Row) -> Result<Option<DateTime>, ValueError> {
		let Some(slot) = self.time else {
			return Ok(None);
		};
		let time = required_stamp(def, row, slot)?;
		let time = Some(time);
		Ok(time)
	}

	fn build_row(&self, row: &Row, stamps: RowStamps) -> Result<EncodedBytes, ValueError> {
		let mut values = Vec::with_capacity(1 + self.data.len());
		values.push(row.value(self.key));
		values.extend(self.data.iter().map(|slot| row.value(*slot)));
		let mut builder = self.shape.allocate_series();
		self.shape.set_values(&mut builder, &values)?;
		builder.set_timestamps(stamps.created_at, stamps.updated_at);
		if let Some(time) = stamps.time {
			builder.set_time(time);
		}
		Ok(EncodedBytes::from(builder.freeze()))
	}
}

struct RowStamps {
	created_at: DateTime,
	updated_at: DateTime,
	time: Option<DateTime>,
}

fn required_stamp(def: &Series, row: &Row, slot: RowSlot) -> Result<DateTime, ValueError> {
	let stamp = row.datetime(slot);
	required(stamp, &def.name, "timestamp")
}

fn required_tag(def: &Series, row: &Row, slot: RowSlot) -> Result<Option<u8>, ValueError> {
	let tag = row.u8(slot);
	let tag = required(tag, &def.name, "tag")?;
	let tag = Some(tag);
	Ok(tag)
}

fn required_partition(def: &Series, row: &Row, slot: RowSlot) -> Result<Option<Partition>, ValueError> {
	let raw = row.blob(slot);
	let raw = required(raw, &def.name, "partition")?;
	let partition = Partition::from_encoded(raw);
	let partition = Some(partition);
	Ok(partition)
}

fn required<T>(cell: Option<T>, series: &str, what: &str) -> Result<T, ValueError> {
	cell.ok_or_else(|| {
		ValueError(Box::new(internal(format!("a column block row of series {series} has no {what}"))))
	})
}

struct SeriesPosition {
	tag: Option<u8>,
	key: u64,
	sequence: u64,
	partition: Option<Partition>,
}

impl SeriesPosition {
	fn tagged_key(&self, def: &Series) -> TaggedKey {
		let storage = StorageId::series(def.id);
		match self.partition.clone() {
			Some(partition) => TaggedKey::PartitionedSeriesRow(PartitionedSeriesRowKey {
				storage,
				partition,
				variant_tag: self.tag,
				key: self.key,
				sequence: self.sequence,
			}),
			None => TaggedKey::SeriesRow(SeriesRowKey {
				storage,
				variant_tag: self.tag,
				key: self.key,
				sequence: self.sequence,
			}),
		}
	}
}

pub(crate) fn column_store(services: &Services, def: &Series) -> Result<Arc<ColumnStore>, ValueError> {
	services.ioc.try_resolve::<Arc<ColumnStore>>().ok_or_else(|| {
		ValueError(Box::new(internal(format!(
			"column store is not registered, cannot read the sealed blocks of series {}",
			def.name
		))))
	})
}

pub fn sealed_series_block(
	services: &Services,
	txn: &mut Transaction<'_>,
	def: &Series,
	block: &ColumnBlock,
) -> Result<Vec<(TaggedKey, EncodedBytes)>, ValueError> {
	let store = column_store(services, def)?;
	let encodings = services.block_encodings.clone();
	let decoder = BlockDecoder::new(encodings);
	let shape = services.catalog.get_or_create_series_shape(txn, def)?;
	let data = load_block(&store, &decoder, block)?;
	let layout = data.layout()?;
	let sealed = SealedSeriesRows::new(def, block, &layout, shape)?;
	read_sealed_rows(&store, def, &sealed, data)
}

fn read_sealed_rows(
	store: &ColumnStore,
	def: &Series,
	sealed: &SealedSeriesRows,
	data: BlockData,
) -> Result<Vec<(TaggedKey, EncodedBytes)>, ValueError> {
	let batch_size = data.len().max(1);
	let mut rows = Vec::with_capacity(data.len());
	for batch in BlockReader::new(Arc::new(data), batch_size, store.session().clone()) {
		for row in batch? {
			let sealed_row = sealed.row(def, &row)?;
			rows.push((sealed_row.key, sealed_row.bytes));
		}
	}
	Ok(rows)
}
