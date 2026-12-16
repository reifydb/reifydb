// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::BTreeMap, ops::Range, sync::Arc};

use reifydb_catalog::store::column_block::create::ColumnBlockToCreate;
use reifydb_core::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		series::Series,
	},
	internal_error,
	key::any::TaggedKey,
};
use reifydb_engine::vm::volcano::scan::column_decode::BlockDecoder;
use reifydb_store_column::{
	block::BlockData,
	bucket::{Bucket, is_closed},
	device::BlockFileKey,
	native::{ColumnWriter, NativeColumn, nullable, with_nullable},
	reader::BlockReader,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		datetime::DateTime,
		identity::IdentityId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::column::{
	actor::series::{EncodedBlock, PartitionScope, SeriesMaterializationActor, commit_admin},
	error::SubStoreError,
};

impl SeriesMaterializationActor {
	pub(crate) fn merge_windows(
		&self,
		series: &Series,
		scope: PartitionScope<'_>,
		now: DateTime,
	) -> Result<(), ValueError> {
		if self.merge_buckets == 0 {
			return Ok(());
		}
		let window_width = self.bucket_width.saturating_mul(self.merge_buckets);
		let mut query_txn = self.engine.begin_query(IdentityId::system())?;
		let blocks = self.engine.catalog().list_column_blocks_for_series_partition(
			&mut Transaction::Query(&mut query_txn),
			series.id,
			scope.partition.clone(),
		)?;
		let mut windows: BTreeMap<u64, Vec<ColumnBlock>> = BTreeMap::new();
		for block in blocks {
			let ColumnBlockSource::Series {
				start,
				..
			} = block.source;
			windows.entry(start - start % window_width).or_default().push(block);
		}
		for (window_start, inputs) in windows {
			if inputs.len() < 2 {
				continue;
			}
			let window = window_start..window_start.saturating_add(window_width);
			let last = Bucket {
				start: window.end - self.bucket_width,
				end: window.end,
				width: self.bucket_width,
			};
			if !is_closed(&last, series, scope.metadata, now, self.seal_delay) {
				continue;
			}
			self.merge_window(series, scope, window, &inputs)?;
		}
		Ok(())
	}

	fn merge_window(
		&self,
		series: &Series,
		scope: PartitionScope<'_>,
		window: Range<u64>,
		inputs: &[ColumnBlock],
	) -> Result<(), ValueError> {
		let decoder = BlockDecoder::new(self.block_encodings.clone());
		let mut decoded = Vec::with_capacity(inputs.len());
		for block in inputs {
			let stored = self
				.block_store
				.open(&BlockFileKey::of(block))?
				.ok_or(SubStoreError::BlockFileMissing {
					block: block.id,
				})?
				.read(None)?;
			decoded.push(decoder.decode(stored)?);
		}
		let schema: Vec<(String, ValueType)> =
			decoded[0].schema.iter().map(|(name, ty, _)| (name.clone(), ty.clone())).collect();
		if decoded.iter().any(|data| {
			data.schema
				.iter()
				.map(|(name, ty, _)| (name, ty))
				.ne(schema.iter().map(|(name, ty)| (name, ty)))
		}) {
			return Ok(());
		}
		let field_types = merged_field_types(&schema, &decoded)?;
		let layout = decoded[0].layout()?;
		let session = self.block_store.session();
		let mut rows = Vec::new();
		for data in decoded {
			let batch_size = data.len().max(1);
			for batch in BlockReader::new(Arc::new(data), batch_size, session.clone()) {
				rows.extend(batch?);
			}
		}
		let mut order = Vec::with_capacity(3);
		let names = series
			.tag
			.map(|_| "tag")
			.into_iter()
			.chain([series.key.column(), SystemColumn::RowNumbers.name()]);
		for name in names {
			let position = layout.position(name).ok_or_else(|| SubStoreError::MissingColumnInBatch {
				column: name.to_string(),
			})?;
			order.push(position);
		}
		rows.sort_by(|left, right| {
			order.iter()
				.map(|position| right.overlay()[*position].cmp(&left.overlay()[*position]))
				.find(|ordering| *ordering != Ordering::Equal)
				.unwrap_or(Ordering::Equal)
		});
		let mut sorted = Vec::with_capacity(schema.len());
		for ((column, (name, ty)), field_type) in layout.columns().iter().zip(schema).zip(field_types) {
			let mut writer = ColumnWriter::new(&field_type);
			for row in &rows {
				writer.append(row, column.slot)?;
			}
			sorted.push(NativeColumn {
				name,
				ty,
				field_type,
				array: writer.finish(),
			});
		}
		let row_count: u64 = inputs.iter().map(|block| block.row_count).sum();
		let encoded = self.encode_columns(series, sorted)?;

		reifydb_assertions! {
			assert_eq!(
				encoded.data.len() as u64,
				row_count,
				"a merge must keep every input row exactly once, otherwise rows are lost or duplicated"
			);
		}

		let stored_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(scope.partition.clone())
		};
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let catalog = self.engine.catalog();
		for input in inputs {
			if catalog.find_column_block(&mut Transaction::Admin(&mut admin), input.id)?.is_none() {
				return Ok(());
			}
		}
		let block = catalog.create_column_block(
			&mut admin,
			ColumnBlockToCreate {
				namespace: series.namespace,
				source: ColumnBlockSource::Series {
					series_id: series.id,
					partition: stored_partition,
					start: window.start,
					end: window.end,
				},
				row_count,
				partition_values: scope.values.to_vec(),
				newest_updated_at: inputs
					.iter()
					.map(|input| input.newest_updated_at)
					.fold(inputs[0].newest_updated_at, Ord::max),
				stats: encoded.stats,
			},
		)?;
		for input in inputs {
			catalog.drop_column_block(&mut admin, input.id)?;
		}
		self.block_store.write(&BlockFileKey::of(&block), &encoded.data)?;
		commit_admin(admin)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn create_block_and_drain_rows(
		&self,
		admin: &mut AdminTransaction,
		series: &Series,
		scope: PartitionScope<'_>,
		bucket: &Bucket,
		keys: &[TaggedKey],
		encoded: EncodedBlock,
		newest_updated_at: DateTime,
	) -> Result<(), ValueError> {
		let stored_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(scope.partition.clone())
		};
		let block = self.engine.catalog().create_column_block(
			admin,
			ColumnBlockToCreate {
				namespace: series.namespace,
				source: ColumnBlockSource::Series {
					series_id: series.id,
					partition: stored_partition,
					start: bucket.start,
					end: bucket.end,
				},
				row_count: encoded.data.len() as u64,
				partition_values: scope.values.to_vec(),
				newest_updated_at,
				stats: encoded.stats,
			},
		)?;
		admin.remove_silent(keys.to_vec())?;
		self.block_store.write(&BlockFileKey::of(&block), &encoded.data)
	}
}

fn merged_field_types(schema: &[(String, ValueType)], blocks: &[BlockData]) -> Result<Vec<FieldType>, ValueError> {
	let mut merged = Vec::with_capacity(schema.len());
	for (index, (name, _)) in schema.iter().enumerate() {
		let first = &blocks[0].columns[index].field_type;
		let optional = blocks.iter().any(|data| nullable(&data.columns[index].field_type));
		let bare = with_nullable(first.clone(), false);
		if let Some(other) = blocks
			.iter()
			.map(|data| &data.columns[index].field_type)
			.find(|field_type| with_nullable((*field_type).clone(), false) != bare)
		{
			return Err(internal_error!(
				"series merge: column {} is {:?} in one block and {:?} in another",
				name,
				first,
				other
			));
		}
		merged.push(with_nullable(bare, optional));
	}
	Ok(merged)
}
