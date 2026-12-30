// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	ops::Range,
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_engine::vm::volcano::{
	query::{Next, QueryContext, QueryNode, query_budget},
	scan::{
		column_encode::{compress_columns, encode_series_block},
		series::SeriesScanNode,
	},
};
use reifydb_model::{
	interface::{
		catalog::{series::Series, storage::StorageId},
		resolved::{ResolvedNamespace, buffer::ResolvedSeries},
	},
	internal_error,
	key::{
		any::TaggedKey,
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	lifecycle::floor::QueryFloor,
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_store_column::{
	bucket::{Bucket, is_closed},
	device::BlockFileKey,
	native::{ColumnWriter, NativeColumn, nullable, with_nullable},
	stats::build_column_stats,
};
use reifydb_transaction_api::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions,
	value::{
		Value,
		datetime::DateTime,
		identity::IdentityId,
		partition::Partition,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::column::{
	actor::series::{
		EncodedBlock, PartitionScope, SeriesMaterializationActor, SeriesMaterializationState, commit_admin,
		missing_namespace, scan_output_schema,
	},
	error::SubStoreError,
};

impl SeriesMaterializationActor {
	pub(crate) fn next_live_key(
		&self,
		tx: &mut Transaction<'_>,
		series: &Series,
		partition: &Partition,
		tags: &[Option<u8>],
		keys: Range<u64>,
	) -> Result<Option<u64>, ValueError> {
		if keys.is_empty() {
			return Ok(None);
		}
		let storage = StorageId::series(series.id);
		let tagged = series.tag.is_some();
		let mut next: Option<u64> = None;
		for tag in tags {
			let range = if series.partition_by.is_empty() {
				SeriesRowKeyRange::scan_range(
					storage,
					tagged,
					*tag,
					Some(keys.start),
					Some(keys.end),
					None,
				)
			} else {
				PartitionedSeriesRowKeyRange::scan_range(
					storage,
					partition.clone(),
					tagged,
					*tag,
					Some(keys.start),
					Some(keys.end),
					None,
				)
			};
			let Some(oldest) = tx.range_rev(range, RangeScope::All, 1)?.next().transpose()? else {
				continue;
			};
			let key = match oldest.key {
				TaggedKey::SeriesRow(row) => row.key,
				TaggedKey::PartitionedSeriesRow(row) => row.key,
				other => {
					return Err(internal_error!(
						"a series row scan yielded a foreign key {:?}",
						other
					));
				}
			};
			next = Some(next.map_or(key, |found| found.min(key)));
		}
		Ok(next)
	}

	pub(crate) fn materialize_bucket(
		&self,
		series: &Series,
		scope: PartitionScope<'_>,
		bucket: &Bucket,
		now: DateTime,
	) -> Result<bool, ValueError> {
		let mut admin = self.engine.begin_admin(IdentityId::system())?;
		if !self.is_still_closed(series, scope.partition.clone(), bucket, now)? {
			return Ok(false);
		}
		let resolved_series = self.resolve_series_target(&mut Transaction::Admin(&mut admin), series)?;
		let tags = self.bucket_scan_tags(&mut Transaction::Admin(&mut admin), series)?;
		let Some((columns, newest_time)) = self.scan_bucket_columns(
			&mut admin,
			resolved_series,
			scope.partition.clone(),
			series,
			bucket,
			&tags,
		)?
		else {
			return Ok(true);
		};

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
					scope.partition.clone(),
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

		let block = self.encode_columns(series, columns)?;

		reifydb_assertions! {
			assert_eq!(
				keys.len(),
				block.data.len(),
				"the seal must drain exactly the rows its block holds, otherwise rows are lost or stored twice"
			);
		}

		self.create_block_and_drain_rows(&mut admin, series, scope, bucket, &keys, block, newest_time)?;
		commit_admin(admin)?;
		Ok(true)
	}

	#[inline]
	fn is_still_closed(
		&self,
		series: &Series,
		partition: Partition,
		bucket: &Bucket,
		now: DateTime,
	) -> Result<bool, ValueError> {
		let mut query = self.engine.begin_query(IdentityId::system())?;
		let latest = self
			.engine
			.catalog()
			.find_series_metadata(&mut Transaction::Query(&mut query), series.id, &[partition])?
			.pop()
			.flatten();
		Ok(latest.is_some_and(|metadata| is_closed(bucket, series, &metadata, now, self.seal_delay)))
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
	fn scan_bucket_columns(
		&self,
		admin: &mut AdminTransaction,
		resolved_series: ResolvedSeries,
		partition: Partition,
		series: &Series,
		bucket: &Bucket,
		tags: &[Option<u8>],
	) -> Result<Option<(Vec<NativeColumn>, DateTime)>, ValueError> {
		let version = admin.version();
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
			io: None,
			returning: None,
		});

		let scan_partition = if series.partition_by.is_empty() {
			None
		} else {
			Some(partition)
		};
		let mut tx = Transaction::Admin(admin);
		let mut ctx = (*context).clone();
		let mut rows = Vec::new();
		let mut layout = None;
		for tag in tags {
			let mut scan = SeriesScanNode::new(
				resolved_series.clone(),
				Some(bucket.start),
				Some(bucket.end),
				*tag,
				scan_partition.clone(),
				Arc::clone(&context),
			)?
			.keep_dictionary_ids();
			while let Some(row) = match scan.next(&mut tx, &mut ctx)? {
				Next::Row(row) => Some(row),
				Next::Done => None,
				Next::Pending(wait) => {
					panic!("volcano returned pending {wait:?} without an async shell")
				}
			} {
				rows.push(row);
			}
			if layout.is_none() {
				layout = Some(scan.layout().clone());
			}
		}
		let Some(layout) = layout.filter(|_| !rows.is_empty()) else {
			return Ok(None);
		};
		let time = SystemColumn::Time.name();
		let position = layout.position(time).ok_or_else(|| SubStoreError::MissingColumnInBatch {
			column: time.to_string(),
		})?;
		let slot = layout.columns()[position].slot;
		let missing = || SubStoreError::MissingColumnInBatch {
			column: time.to_string(),
		};
		let mut newest_time = None;
		for row in &rows {
			newest_time = newest_time.max(Some(row.datetime(slot).ok_or_else(missing)?));
		}
		let newest_time = newest_time.ok_or_else(missing)?;

		let schema = scan_output_schema(series);
		let mut columns = Vec::with_capacity(schema.len());
		for (name, ty) in schema {
			let system = SystemColumn::from_name(&name);
			if system == Some(SystemColumn::CommitVersion) {
				let field_type = FieldType::from(ty.clone());
				let mut writer = ColumnWriter::new(&field_type);
				for _ in &rows {
					writer.append_value(Value::Uint64(version.0))?;
				}
				columns.push(NativeColumn {
					name,
					ty,
					field_type,
					array: writer.finish(),
				});
				continue;
			}
			let position = layout.position(&name).ok_or_else(|| SubStoreError::MissingColumnInBatch {
				column: name.clone(),
			})?;
			let column = &layout.columns()[position];
			let field_type = match system {
				Some(_) => FieldType::from(ty.clone()),
				None => {
					let declared = FieldType {
						sumtype: None,
						..column.field_type.clone()
					};
					match &declared.value_type {
						ValueType::Any => resolved_field_type(
							rows.iter().map(|row| row.value(column.slot)),
						)?,
						_ => {
							let optional = nullable(&declared)
								|| rows.iter().any(|row| !row.is_defined(column.slot));
							with_nullable(declared, optional)
						}
					}
				}
			};
			let mut writer = ColumnWriter::new(&field_type);
			for row in &rows {
				writer.append(row, column.slot)?;
			}
			columns.push(NativeColumn {
				name,
				ty,
				field_type,
				array: writer.finish(),
			});
		}
		Ok(Some((columns, newest_time)))
	}

	#[inline]
	pub(crate) fn bucket_scan_tags(
		&self,
		tx: &mut Transaction<'_>,
		series: &Series,
	) -> Result<Vec<Option<u8>>, ValueError> {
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

	pub(crate) fn encode_columns(
		&self,
		series: &Series,
		columns: Vec<NativeColumn>,
	) -> Result<EncodedBlock, ValueError> {
		let stats = build_column_stats(&columns, self.compressor.session())?;
		let data = match &series.encoding {
			None => compress_columns(columns, &self.compressor)?,
			Some(encoding) => {
				encode_series_block(columns, series, encoding, &self.block_encodings, &self.compressor)?
			}
		};
		Ok(EncodedBlock {
			data,
			stats,
		})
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

fn resolved_field_type(values: impl Iterator<Item = Value>) -> Result<FieldType, ValueError> {
	let mut found: Option<ValueType> = None;
	let mut optional = false;
	for value in values {
		let value_type = match value {
			Value::None {
				..
			} => {
				optional = true;
				continue;
			}
			Value::Enum(..) => ValueType::Utf8,
			value => value.get_type(),
		};
		match &found {
			None => found = Some(value_type),
			Some(known) if *known == value_type => {}
			Some(known) => {
				return Err(internal_error!(
					"a sealed column declared any holds {} and {} values",
					known,
					value_type
				));
			}
		}
	}
	Ok(with_nullable(FieldType::from(found.unwrap_or(ValueType::Any)), optional))
}
