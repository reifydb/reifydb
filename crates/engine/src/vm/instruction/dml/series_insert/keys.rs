// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	error::CoreError,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			series::{Series, SeriesKey, SeriesPartitionMetadata, TimestampPrecision},
			storage::StorageId,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedSeries, object::ResolvedObject},
	},
	internal_error,
	key::any::TaggedKey,
	partition::{BatchPartitions, partition_key_type, partition_of_values},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_flow::writer::series::{SeriesRowAddress, update_series_metadata_for_insert};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{identity::IdentityId, partition::Partition, row_number::RowNumber, value_type::ValueType},
};

use crate::{
	error::EngineError,
	vm::{
		instruction::dml::{columns::CastRows, context::SeriesTarget},
		services::Services,
		volcano::query::{QueryContext, query_budget},
	},
};

pub(crate) fn series_partition_indices(series: &Series) -> Result<Vec<usize>, ValueError> {
	series.partition_by
		.iter()
		.map(|name| {
			series.columns.iter().position(|c| c.name == *name).ok_or_else(|| {
				internal_error!("partition column {} missing from series {}", name, series.name)
			})
		})
		.collect()
}

pub(crate) fn series_key_partitioned(series: &Series) -> bool {
	series.partition_by.iter().any(|name| name == series.key.column())
}

pub(crate) fn generate_partition_keys(
	services: &Services,
	series: &Series,
	keys: &mut [Option<u64>],
) -> Result<(), ValueError> {
	for key in keys {
		fill_partition_key(services, series, key)?;
	}
	Ok(())
}

fn fill_partition_key(services: &Services, series: &Series, key: &mut Option<u64>) -> Result<(), ValueError> {
	if key.is_some() {
		return Ok(());
	}
	let SeriesKey::DateTime {
		precision,
		..
	} = &series.key
	else {
		return refuse_missing_key(series);
	};
	let timestamp = generate_timestamp(services, precision);
	let generated = Some(timestamp);
	*key = generated;
	Ok(())
}

fn refuse_missing_key(series: &Series) -> Result<(), ValueError> {
	let column = series.key.column();
	Err(EngineError::SeriesKeyPartitionNeedsKey {
		series: series.name.clone(),
		column: column.to_string(),
		fragment: Fragment::internal(column),
	}
	.into())
}

pub(crate) fn series_row_partitions(
	series: &Series,
	cast: &CastRows,
	keys: Option<&[u64]>,
) -> Result<BatchPartitions, ValueError> {
	let indices = series_partition_indices(series)?;
	partition_rows(series, cast, keys, &indices)
}

fn partition_rows(
	series: &Series,
	cast: &CastRows,
	keys: Option<&[u64]>,
	indices: &[usize],
) -> Result<BatchPartitions, ValueError> {
	let mut partitions = BatchPartitions::default();
	if indices.is_empty() {
		return Ok(partitions);
	}
	let key_column = series.key.column();
	let types: Vec<ValueType> =
		indices.iter().map(|&index| partition_key_type(&series.columns[index].constraint)).collect();
	let mut seen: HashSet<Partition> = HashSet::new();
	for row in 0..cast.len() {
		let mut values = Vec::with_capacity(indices.len());
		for &index in indices {
			values.push(match (series.columns[index].name == key_column, keys) {
				(true, Some(keys)) => series.key_from_u64(keys[row]),
				(true, None) => {
					return Err(internal_error!(
						"series {} is partitioned by its key {} but no key column was given",
						series.name,
						key_column
					));
				}
				(false, _) => cast.value(row, index).clone(),
			});
		}
		let partition = partition_of_values(&values, &types)?;
		if seen.insert(partition.clone()) {
			partitions.distinct.push(partition.clone());
		}
		partitions.rows.push(partition);
	}
	Ok(partitions)
}

pub(crate) struct AssignedKeys {
	pub(crate) keys: Vec<u64>,
	pub(crate) storage: Vec<TaggedKey>,
	pub(crate) row_numbers: Vec<RowNumber>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn assign_series_keys(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	series: &Series,
	partitions: &[Partition],
	keys: Vec<Option<u64>>,
	tags: &[Option<u8>],
	metadata: &mut HashMap<Partition, SeriesPartitionMetadata>,
	mut generate: impl FnMut(&SeriesPartitionMetadata) -> Result<u64, ValueError>,
) -> Result<AssignedKeys, ValueError> {
	let storage_id = StorageId::series(series.id);
	let partitioned = !partitions.is_empty();
	let first_number = match partitioned {
		true => Some(catalog.reserve_series_row_numbers(txn, series.id, keys.len() as u64)?.0),
		false => None,
	};
	let mut assigned = AssignedKeys {
		keys: Vec::with_capacity(keys.len()),
		storage: Vec::with_capacity(keys.len()),
		row_numbers: Vec::with_capacity(keys.len()),
	};
	let mut missing: Vec<Partition> = (0..keys.len())
		.map(|row| partitions.get(row).cloned().unwrap_or_default())
		.filter(|partition| !metadata.contains_key(partition))
		.collect();
	missing.sort_unstable();
	missing.dedup();
	if !missing.is_empty() {
		let loaded = catalog.find_series_metadata(txn, series.id, &missing)?;
		for (partition, found) in missing.into_iter().zip(loaded) {
			metadata.insert(partition, found.unwrap_or_default());
		}
	}
	for (row, (given, &variant_tag)) in keys.into_iter().zip(tags).enumerate() {
		let partition = partitions.get(row).cloned().unwrap_or_default();
		let partition_metadata = metadata.entry(partition.clone()).or_default();
		let key_value = match given {
			Some(key_value) => key_value,
			None => generate(partition_metadata)?,
		};
		partition_metadata.sequence_counter += 1;
		let sequence = match first_number {
			Some(first) => first + row as u64,
			None => partition_metadata.sequence_counter,
		};
		update_series_metadata_for_insert(partition_metadata, key_value);
		let storage_key = SeriesRowAddress {
			storage: storage_id,
			partition: partitioned.then_some(partition),
			variant_tag,
			key: key_value,
			sequence,
		}
		.tagged();
		assigned.keys.push(key_value);
		assigned.storage.push(storage_key);
		assigned.row_numbers.push(RowNumber::from(sequence));
	}
	Ok(assigned)
}

#[inline]
pub(crate) fn build_insert_series_query_context(
	services: &Arc<Services>,
	target: &SeriesTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> Arc<QueryContext> {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let series_ident = Fragment::internal(target.series.name.clone());
	let resolved_series = ResolvedSeries::new(series_ident, resolved_namespace, target.series.clone());
	Arc::new(QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Series(resolved_series)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	})
}

#[inline]
pub(crate) fn generate_series_key(
	services: &Arc<Services>,
	series: &Series,
	metadata: &SeriesPartitionMetadata,
) -> Result<u64, ValueError> {
	let SeriesKey::DateTime {
		precision,
		..
	} = &series.key
	else {
		return next_integer_key(series, metadata);
	};
	let timestamp = generate_timestamp(services, precision);
	Ok(timestamp)
}

fn next_integer_key(series: &Series, metadata: &SeriesPartitionMetadata) -> Result<u64, ValueError> {
	let Some(key_type) = series.key_column_type() else {
		return Err(internal_error!("series {} has no key column type", series.name));
	};
	let max = match key_type {
		ValueType::Int8 => i8::MAX as u64,
		ValueType::Int16 => i16::MAX as u64,
		ValueType::Int32 => i32::MAX as u64,
		ValueType::Int64 => i64::MAX as u64,
		ValueType::Uint8 => u8::MAX as u64,
		ValueType::Uint16 => u16::MAX as u64,
		ValueType::Uint32 => u32::MAX as u64,
		_ => u64::MAX,
	};
	match metadata.newest_key.checked_add(1) {
		Some(next) if next <= max => Ok(next),
		_ => Err(CoreError::SequenceExhausted {
			value_type: key_type,
		}
		.into()),
	}
}

fn generate_timestamp(services: &Services, precision: &TimestampPrecision) -> u64 {
	let now = services.runtime_context.clock.now();
	let scaled = match precision {
		TimestampPrecision::Second => now.to_secs(),
		TimestampPrecision::Millisecond => now.to_millis(),
		TimestampPrecision::Microsecond => now.to_micros(),
		TimestampPrecision::Nanosecond => now.to_nanos(),
	};
	u64::try_from(scaled).expect("clock is never before the Unix epoch")
}
