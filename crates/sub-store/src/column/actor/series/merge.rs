// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Range, sync::Arc};

use arrow_array::{ArrayRef, UInt32Array};
use arrow_ord::sort::{SortColumn, SortOptions, lexsort_to_indices};
use arrow_schema::FieldRef;
use arrow_select::take::take;
use reifydb_catalog::store::column_block::create::ColumnBlockToCreate;
use reifydb_core::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource, ColumnStats},
		series::Series,
	},
	key::any::TaggedKey,
	value::batch::combine::concat_columns,
};
use reifydb_engine::vm::volcano::scan::column_decode::{BlockDecoder, Decoded};
use reifydb_store_column::{
	block::BlockData,
	bucket::{Bucket, is_closed},
	convert::to_arrow,
	device::BlockFileKey,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{datetime::DateTime, identity::IdentityId, system_columns::SystemColumn, value_type::ValueType},
};

use crate::column::{
	actor::series::{PartitionScope, SeriesMaterializationActor, arrow_error, commit_admin},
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
			scope.partition,
		)?;
		let mut windows: BTreeMap<u64, Vec<ColumnBlock>> = BTreeMap::new();
		for block in blocks {
			if let ColumnBlockSource::Series {
				start,
				..
			} = block.source
			{
				windows.entry(start - start % window_width).or_default().push(block);
			}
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
		let decoder = BlockDecoder::new(self.block_encodings.clone(), self.block_store.session().clone());
		let mut per_block = Vec::with_capacity(inputs.len());
		for block in inputs {
			let stored = self
				.block_store
				.open(&BlockFileKey::of(block))?
				.ok_or(SubStoreError::BlockFileMissing {
					block: block.id,
				})?
				.read(None)?;
			let Decoded::Block(data) = decoder.decode(stored, None)? else {
				return Err(SubStoreError::BlockFileMissing {
					block: block.id,
				}
				.into());
			};
			per_block.push(self.block_columns(&data)?);
		}
		let schema: Vec<(String, ValueType)> =
			per_block[0].iter().map(|(name, ty, _)| (name.clone(), ty.clone())).collect();
		if per_block.iter().any(|columns| {
			columns.iter().map(|(name, ty, _)| (name, ty)).ne(schema.iter().map(|(name, ty)| (name, ty)))
		}) {
			return Ok(());
		}
		let mut merged = Vec::with_capacity(schema.len());
		for (index, (name, ty)) in schema.iter().enumerate() {
			let parts: Vec<(FieldRef, ArrayRef)> =
				per_block.iter().map(|columns| columns[index].2.clone()).collect();
			merged.push((name.clone(), ty.clone(), concat_columns(&parts)?));
		}
		let order = merge_order(series, &merged)?;
		let mut sorted = Vec::with_capacity(merged.len());
		for (name, ty, (field, array)) in merged {
			sorted.push((name, ty, (field, take(array.as_ref(), &order, None).map_err(arrow_error)?)));
		}
		let row_count: u64 = inputs.iter().map(|block| block.row_count).sum();
		let (data, stats) = self.encode_columns(series, sorted)?;

		reifydb_assertions! {
			assert_eq!(
				data.len() as u64,
				row_count,
				"a merge must keep every input row exactly once, otherwise rows are lost or duplicated"
			);
		}

		let stored_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(scope.partition)
		};
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let catalog = self.engine.catalog();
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
				stats,
			},
		)?;
		for input in inputs {
			catalog.drop_column_block(&mut admin, input.id)?;
		}
		self.block_store.write(&BlockFileKey::of(&block), &data)?;
		commit_admin(admin)
	}

	fn block_columns(
		&self,
		data: &BlockData,
	) -> Result<Vec<(String, ValueType, (FieldRef, ArrayRef))>, ValueError> {
		let session = self.block_store.session();
		let mut columns = Vec::with_capacity(data.columns.len());
		for ((name, ty, _), chunks) in data.schema.iter().zip(&data.columns) {
			let mut parts = Vec::with_capacity(chunks.chunks.len());
			for chunk in &chunks.chunks {
				parts.push(to_arrow(session, name, &chunks.field_type, chunk.clone())?);
			}
			columns.push((name.clone(), ty.clone(), concat_columns(&parts)?));
		}
		Ok(columns)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn create_block_and_drain_rows(
		&self,
		admin: &mut AdminTransaction,
		series: &Series,
		scope: PartitionScope<'_>,
		stats: &[ColumnStats],
		bucket: &Bucket,
		keys: &[TaggedKey],
		data: Arc<BlockData>,
	) -> Result<(), ValueError> {
		let stored_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(scope.partition)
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
				row_count: data.len() as u64,
				partition_values: scope.values.to_vec(),
				stats: stats.to_vec(),
			},
		)?;
		admin.remove_silent(keys.to_vec())?;
		self.block_store.write(&BlockFileKey::of(&block), data.as_ref())
	}
}

fn merge_order(
	series: &Series,
	columns: &[(String, ValueType, (FieldRef, ArrayRef))],
) -> Result<UInt32Array, ValueError> {
	let descending = Some(SortOptions {
		descending: true,
		nulls_first: false,
	});
	let mut keys = Vec::with_capacity(3);
	let names = series.tag.map(|_| "tag").into_iter().chain([series.key.column(), SystemColumn::RowNumbers.name()]);
	for name in names {
		let (_, _, (_, array)) = columns.iter().find(|(column, _, _)| column == name).ok_or_else(|| {
			SubStoreError::MissingColumnInBatch {
				column: name.to_string(),
			}
		})?;
		keys.push(SortColumn {
			values: array.clone(),
			options: descending,
		});
	}
	lexsort_to_indices(&keys, None).map_err(arrow_error)
}
