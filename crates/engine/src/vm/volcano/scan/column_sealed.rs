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
use reifydb_store_column::{reader::BlockReader, store::ColumnStore};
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
			Some(slot) => Ok(Some(row.u8(slot).ok_or_else(|| corrupt(def.name.as_str(), "tag"))?)),
			None => Ok(None),
		}
	}

	pub(crate) fn key(&self, def: &Series, row: &Row) -> Result<u64, ValueError> {
		def.key_to_u64(row.value(self.key)).ok_or_else(|| corrupt(def.name.as_str(), "key"))
	}

	pub(crate) fn row(&self, def: &Series, row: &Row) -> Result<SealedRow, ValueError> {
		let tag = self.tag(def, row)?;
		let key_value = row.value(self.key);
		let key = def.key_to_u64(key_value.clone()).ok_or_else(|| corrupt(def.name.as_str(), "key"))?;
		let sequence = row.u64(self.row_number).ok_or_else(|| corrupt(def.name.as_str(), "row number"))?;
		let partition = match self.partition {
			Some(slot) => {
				Some(Partition(row.u128(slot).ok_or_else(|| corrupt(def.name.as_str(), "partition"))?))
			}
			None => None,
		};

		let mut values = Vec::with_capacity(1 + self.data.len());
		values.push(key_value);
		values.extend(self.data.iter().map(|slot| row.value(*slot)));
		let mut builder = self.shape.allocate_series();
		self.shape.set_values(&mut builder, &values);
		builder.set_timestamps(
			datetime(row, self.created_at, def.name.as_str())?,
			datetime(row, self.updated_at, def.name.as_str())?,
		);
		if let Some(slot) = self.time {
			builder.set_time(datetime(row, slot, def.name.as_str())?);
		}

		let storage = StorageId::series(def.id);
		let tagged = match partition {
			Some(partition) => TaggedKey::PartitionedSeriesRow(PartitionedSeriesRowKey {
				storage,
				partition,
				variant_tag: tag,
				key,
				sequence,
			}),
			None => TaggedKey::SeriesRow(SeriesRowKey {
				storage,
				variant_tag: tag,
				key,
				sequence,
			}),
		};
		Ok(SealedRow {
			key: tagged,
			bytes: EncodedBytes::from(builder.freeze()),
			key_value: key,
			sequence,
			tag,
			partition,
		})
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
	let decoder = BlockDecoder::new(services.block_encodings.clone());
	let shape = services.catalog.get_or_create_series_shape(txn, def)?;
	let data = load_block(&store, &decoder, block)?;
	let sealed = SealedSeriesRows::new(def, block, &data.layout()?, shape)?;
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

fn datetime(row: &Row, slot: RowSlot, series: &str) -> Result<DateTime, ValueError> {
	row.datetime(slot).ok_or_else(|| corrupt(series, "timestamp"))
}

fn corrupt(series: &str, what: &str) -> ValueError {
	ValueError(Box::new(internal(format!("a column block row of series {series} has no {what}"))))
}
