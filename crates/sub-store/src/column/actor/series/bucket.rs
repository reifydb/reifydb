// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{FieldRef, Schema};
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::{column_block::ColumnStats, series::Series, storage::StorageId},
		resolved::{ResolvedNamespace, buffer::ResolvedSeries},
	},
	key::series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	internal_error,
	lifecycle::floor::QueryFloor,
};
use reifydb_engine::vm::volcano::{
	border::next_batch,
	query::{QueryContext, query_budget},
	scan::{
		column_encode::{compress_columns, encode_series_block},
		series::SeriesScanNode,
	},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_store_column::{block::BlockData, bucket::Bucket, device::BlockFileKey};
use reifydb_transaction::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions,
	value::{
		datetime::DateTime,
		identity::IdentityId,
		partition::Partition,
		value_type::{
			ValueType,
			field::{from_field, to_field},
		},
	},
};

use crate::column::{
	actor::{
		batches::{arrow_columns_from_batches, stats_from_arrow},
		series::{
			PartitionScope, SeriesMaterializationActor, SeriesMaterializationState, commit_admin,
			missing_namespace, scan_output_schema,
		},
	},
	error::SubStoreError,
};

impl SeriesMaterializationActor {
	pub(crate) fn materialize_bucket(
		&self,
		series: &Series,
		scope: PartitionScope<'_>,
		bucket: &Bucket,
	) -> Result<(), ValueError> {
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		let sealed_at_commit_version = admin.version();
		let resolved_series = self.resolve_series_target(&mut Transaction::Admin(&mut admin), series)?;
		let tags = self.bucket_scan_tags(&mut Transaction::Admin(&mut admin), series)?;
		let batches =
			self.scan_bucket_batches(&mut admin, resolved_series, scope.partition, series, bucket, &tags)?;
		if batches.iter().all(|batch| batch.num_rows() == 0) {
			return Ok(());
		}

		let storage = StorageId::series(series.id);
		let tagged = series.tag.is_some();
		let mut keys = Vec::new();
		let mut tx = Transaction::Admin(&mut admin);
		for tag in &tags {
			let range = if series.partition_by.is_empty() {
				SeriesRowKeyRange::scan_range(
					storage,
					tagged,
					*tag,
					Some(bucket.start),
					Some(bucket.end),
					None,
				)
			} else {
				PartitionedSeriesRowKeyRange::scan_range(
					storage,
					scope.partition,
					tagged,
					*tag,
					Some(bucket.start),
					Some(bucket.end),
					None,
				)
			};
			for row in tx.range(range, RangeScope::All, 1024)? {
				keys.push(row?.key);
			}
		}

		let (data, stats) = self.build_column_block(series, batches, sealed_at_commit_version)?;

		reifydb_assertions! {
			assert_eq!(
				keys.len(),
				data.len(),
				"the seal must drain exactly the rows its block holds, otherwise rows are lost or stored twice"
			);
		}

		self.create_block_and_drain_rows(&mut admin, series, scope, &stats, bucket, &keys, Arc::new(data))?;
		commit_admin(admin)
	}

	#[inline]
	fn resolve_series_target(
		&self,
		tx: &mut Transaction<'_>,
		series: &Series,
	) -> Result<ResolvedSeries, ValueError> {
		let catalog = self.engine.catalog();
		let namespace_def =
			catalog.find_namespace(tx, series.namespace)?.ok_or_else(|| missing_namespace(series))?;
		let resolved_namespace =
			ResolvedNamespace::new(Fragment::internal(namespace_def.name()), namespace_def.clone());
		Ok(ResolvedSeries::new(Fragment::internal(series.name.clone()), resolved_namespace, series.clone()))
	}

	#[inline]
	fn scan_bucket_batches(
		&self,
		admin: &mut AdminTransaction,
		resolved_series: ResolvedSeries,
		partition: Partition,
		series: &Series,
		bucket: &Bucket,
		tags: &[Option<u8>],
	) -> Result<Vec<RecordBatch>, ValueError> {
		let services = self.engine.services();
		let memory = query_budget(&services);
		let context = Arc::new(QueryContext {
			services,
			source: None,
			batch_size: 1024,
			params: Params::None,
			symbols: SymbolTable::new(),
			identity: IdentityId::system(),
			memory,
			statement: admin.context().statement,
		});

		let scan_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(partition)
		};
		let mut tx = Transaction::Admin(admin);
		let mut ctx = (*context).clone();
		let mut batches = Vec::new();
		for tag in tags {
			let mut scan = SeriesScanNode::new(
				resolved_series.clone(),
				Some(bucket.start),
				Some(bucket.end),
				*tag,
				scan_partition,
				Arc::clone(&context),
			)?;
			while let Some(batch) = next_batch(&mut scan, &mut tx, &mut ctx)? {
				batches.push(without_sumtype_marks(batch)?);
			}
		}
		Ok(batches)
	}

	#[inline]
	fn bucket_scan_tags(&self, tx: &mut Transaction<'_>, series: &Series) -> Result<Vec<Option<u8>>, ValueError> {
		let Some(sumtype) = series.tag else {
			return Ok(vec![None]);
		};
		let definition =
			self.engine.catalog().find_sumtype(tx, sumtype)?.ok_or(SubStoreError::SumTypeMissing {
				sumtype,
				series: series.id,
			})?;
		let mut tags: Vec<u8> = definition.variants.iter().map(|variant| variant.tag).collect();
		tags.sort_unstable_by(|left, right| right.cmp(left));
		Ok(tags.into_iter().map(Some).collect())
	}

	#[inline]
	fn build_column_block(
		&self,
		series: &Series,
		batches: Vec<RecordBatch>,
		version: CommitVersion,
	) -> Result<(BlockData, Vec<ColumnStats>), ValueError> {
		let schema = scan_output_schema(series);
		self.encode_columns(series, arrow_columns_from_batches(&schema, &batches, version)?)
	}

	pub(crate) fn encode_columns(
		&self,
		series: &Series,
		columns: Vec<(String, ValueType, (FieldRef, ArrayRef))>,
	) -> Result<(BlockData, Vec<ColumnStats>), ValueError> {
		let stats = stats_from_arrow(&columns, self.block_store.session())?;
		let data = match &series.encoding {
			None => compress_columns(columns, &self.compressor)?,
			Some(encoding) => {
				encode_series_block(columns, series, encoding, &self.block_encodings, &self.compressor)?
			}
		};
		Ok((data, stats))
	}

	pub(crate) fn sweep_unnamed_files(
		&self,
		state: &mut SeriesMaterializationState,
		query_txn: &mut QueryTransaction,
		catalog: &Catalog,
		now: DateTime,
	) -> Result<(), ValueError> {
		let named: HashSet<(u64, u64)> = catalog
			.list_column_blocks(&mut Transaction::Query(query_txn))?
			.iter()
			.map(|block| {
				let key = BlockFileKey::of(block);
				(key.dir, key.name)
			})
			.collect();
		let delay = self.merge_file_delay.to_std();
		let snapshot = query_txn.version();
		let floor = self.engine.effective_gc_cutoff();
		let mut unnamed = HashMap::new();
		for key in self.block_store.list()? {
			let id = (key.dir, key.name);
			if named.contains(&id) {
				continue;
			}
			let (first_seen, unnamed_at) = state.unnamed_files.get(&id).copied().unwrap_or((now, snapshot));
			if now.saturating_duration_since(first_seen).to_std() >= delay && floor >= unnamed_at {
				self.block_store.remove(&key)?;
			} else {
				unnamed.insert(id, (first_seen, unnamed_at));
			}
		}
		state.unnamed_files = unnamed;
		Ok(())
	}
}

fn without_sumtype_marks(batch: RecordBatch) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema();
	let mut fields = Vec::with_capacity(schema.fields().len());
	for field in schema.fields() {
		let mut field_type = from_field(field)?;
		match field_type.sumtype.take() {
			Some(_) => fields.push(Arc::new(
				to_field(field.name(), &field_type).with_nullable(field.is_nullable()),
			)),
			None => fields.push(field.clone()),
		}
	}
	RecordBatch::try_new_with_options(
		Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
		batch.columns().to_vec(),
		&RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
	)
	.map_err(|error| internal_error!("seal batch: {}", error))
}
