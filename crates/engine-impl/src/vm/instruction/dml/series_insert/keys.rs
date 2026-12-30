// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_engine_api::error::EngineError;
use reifydb_flow::writer::series::{SeriesInsertTally, SeriesRowAddress, apply_series_metadata_after_insert};
use reifydb_model::{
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
	partition::{BatchPartitions, layout::PartitionLayout},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		datetime::DateTime, identity::IdentityId, partition::Partition, row_number::RowNumber,
		value_type::ValueType,
	},
};

use crate::{
	partition::key_partitions,
	vm::{
		instruction::dml::{columns::CastRows, context::SeriesTarget},
		services::Services,
		volcano::query::{QueryContext, io::IoSlot, query_budget},
	},
};

pub(crate) fn series_key_partitioned(series: &Series) -> bool {
	series.partition_by.iter().any(|declared| declared.name == series.key.column())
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
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	series: &Series,
	cast: &CastRows,
	keys: Option<&[u64]>,
) -> Result<BatchPartitions, ValueError> {
	let layout = PartitionLayout::of(&series.columns, &series.partition_by);
	if layout.is_empty() {
		return Ok(BatchPartitions::default());
	}
	let key_column = series.key.column();
	let mut rows = Vec::with_capacity(cast.len());
	for row in 0..cast.len() {
		let mut values = Vec::with_capacity(layout.indices().len());
		for &index in layout.indices() {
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
		rows.push(values);
	}
	key_partitions(catalog, txn, &layout, rows)
}

pub(crate) struct AssignedKeys {
	pub(crate) keys: Vec<u64>,
	pub(crate) storage: Vec<TaggedKey>,
	pub(crate) row_numbers: Vec<RowNumber>,
}

pub(crate) enum MissingKeys<'a> {
	Refuse,
	Generate(&'a Arc<Services>),
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn assign_series_keys(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	series: &Series,
	partitions: &[Partition],
	keys: Vec<Option<u64>>,
	tags: &[Option<u8>],
	tallies: &mut HashMap<Partition, SeriesInsertTally>,
	missing: MissingKeys<'_>,
) -> Result<AssignedKeys, ValueError> {
	let storage_id = StorageId::series(series.id);
	let partitioned = !partitions.is_empty();
	let mut assigned = AssignedKeys {
		keys: Vec::with_capacity(keys.len()),
		storage: Vec::with_capacity(keys.len()),
		row_numbers: Vec::with_capacity(keys.len()),
	};
	if keys.is_empty() {
		return Ok(assigned);
	}
	let first_number = catalog.reserve_series_row_numbers(txn, series.id, keys.len() as u64)?.0;
	let mut numbered = load_numbered_partitions(catalog, txn, series, partitions, &keys, tallies)?;
	for (row, (given, &variant_tag)) in keys.into_iter().zip(tags).enumerate() {
		let partition = partitions.get(row).cloned().unwrap_or_default();
		let newest = numbered.get_mut(&partition);
		let key_value = match (given, &missing, &series.key) {
			(Some(key_value), ..) => key_value,
			(None, MissingKeys::Refuse, _) => {
				return Err(internal_error!("series {} kept a row without a key", series.name));
			}
			(
				None,
				MissingKeys::Generate(services),
				SeriesKey::DateTime {
					precision,
					..
				},
			) => generate_timestamp(services, precision),
			(None, MissingKeys::Generate(_), _) => {
				let newest = newest.as_deref().expect("a partition that generates keys is loaded");
				next_integer_key(series, newest)?
			}
		};
		if let Some(newest) = newest {
			let mut tally = SeriesInsertTally::new();
			tally.record(key_value);
			apply_series_metadata_after_insert(newest, &tally, DateTime::default());
		}
		tallies.entry(partition.clone()).or_default().record(key_value);
		let sequence = first_number + row as u64;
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

fn load_numbered_partitions(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	series: &Series,
	partitions: &[Partition],
	keys: &[Option<u64>],
	tallies: &HashMap<Partition, SeriesInsertTally>,
) -> Result<HashMap<Partition, SeriesPartitionMetadata>, ValueError> {
	if matches!(series.key, SeriesKey::DateTime { .. }) {
		return Ok(HashMap::new());
	}
	let wanted: Vec<Partition> = keys
		.iter()
		.enumerate()
		.filter(|(_, key)| key.is_none())
		.map(|(row, _)| partitions.get(row).cloned().unwrap_or_default())
		.collect::<BTreeSet<_>>()
		.into_iter()
		.collect();
	if wanted.is_empty() {
		return Ok(HashMap::new());
	}
	let found = catalog.find_series_metadata(txn, series.id, &wanted)?;
	Ok(wanted
		.into_iter()
		.zip(found)
		.map(|(partition, found)| {
			let mut metadata = found.unwrap_or_default();
			if let Some(tally) = tallies.get(&partition) {
				apply_series_metadata_after_insert(&mut metadata, tally, DateTime::default());
			}
			(partition, metadata)
		})
		.collect())
}

#[inline]
pub(crate) fn build_insert_series_query_context(
	services: &Arc<Services>,
	target: &SeriesTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
	io: Option<IoSlot>,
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
		io,
		returning: None,
	})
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
