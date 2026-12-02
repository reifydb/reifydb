// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape};
use reifydb_core::{
	delta::Delta,
	interface::catalog::{
		namespace::Namespace,
		object::ObjectId,
		policy::PolicyTargetType,
		series::{Series, SeriesPartitionMetadata, decode_series_partition_metadata},
		storage::StorageId,
	},
	internal_error,
	key::{any::TaggedKey, series::SeriesPartitionMetadataKey},
};
use reifydb_transaction::{
	multi::transaction::write::Rewrite,
	transaction::{Transaction, command::CommandTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{column_view::ColumnView, partition::Partition},
};

use crate::{
	bulk_insert::{
		SeriesInsertResult,
		builder::{
			ValidationMode, Writer,
			checks::{Checked, Checks, check_rows, enforce_write_policies, key_column_index, stamp},
			table::resolve_namespace,
		},
		storage::series::PendingSeriesInsert,
		validation::coerce_columns,
	},
	partition::resolve_partitions,
	transaction::operation::series::{SeriesRows, write_series_rows},
	vm::instruction::dml::{
		columns::{CastColumns, intern_dictionary_columns, sumtype_variant_tags},
		series_insert::{
			keys::{assign_series_keys, series_batch_partitions},
			metadata::write_inserted_series_metadata,
		},
		time::{RowTime, populator_index},
	},
};

pub(crate) fn execute_series_insert<V: ValidationMode>(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending: &PendingSeriesInsert,
) -> Result<SeriesInsertResult, ValueError> {
	let catalog = writer.catalog;
	let (namespace, series) = resolve_series(catalog, txn, pending)?;
	let mut metadata_by_partition: HashMap<Partition, SeriesPartitionMetadata> = HashMap::new();
	let mut inserted_keys: HashMap<Partition, Vec<u64>> = HashMap::new();
	let shape = catalog.get_or_create_series_shape(&mut Transaction::Command(txn), &series)?;
	let sumtype = series.tag.map(|id| catalog.get_sumtype(&mut Transaction::Command(txn), id)).transpose()?;
	let (columns, tags) = coerce_columns(
		&pending.rows,
		&pending.batches,
		&series.columns,
		sumtype.as_ref(),
		&series.name,
		&writer.coercer,
	)?;
	let rows = pending.row_count();
	let inserted = if rows == 0 {
		0
	} else {
		enforce_write_policies(writer, txn, &namespace, &series.name, PolicyTargetType::Series, &columns)?;
		let variant_tags = sumtype_variant_tags(catalog, &mut Transaction::Command(txn), &series.columns)?;
		let checked = check_rows::<V>(
			&Checks {
				name: &series.name,
				columns: &series.columns,
				filled: &vec![Vec::new(); series.columns.len()],
				series: Some(&series),
				time: &series.time,
				variant_tags: &variant_tags,
			},
			&columns,
			tags,
			rows,
		)?;
		insert_series_rows(
			writer,
			txn,
			&series,
			&shape,
			columns,
			checked,
			&mut metadata_by_partition,
			&mut inserted_keys,
		)?
	};
	let now = writer.now;
	let updates: Vec<(Partition, SeriesPartitionMetadata, Vec<u64>)> = metadata_by_partition
		.into_iter()
		.map(|(partition, metadata)| {
			let keys = inserted_keys.remove(&partition).unwrap_or_default();
			(partition, metadata, keys)
		})
		.collect();
	let partitions: Vec<Partition> = updates.iter().map(|(partition, _, _)| *partition).collect();
	write_inserted_series_metadata(
		catalog,
		&mut Transaction::Command(txn),
		&series,
		updates,
		now,
		V::VALIDATED && series.partition_by.is_empty(),
	)?;
	if !V::VALIDATED && series.partition_by.is_empty() {
		for partition in partitions {
			txn.rewrite_on(
				&SeriesPartitionMetadataKey::new(series.id, partition).into(),
				renumber_series_rows(StorageId::series(series.id), partition),
			)?;
		}
	}
	Ok(SeriesInsertResult {
		namespace: pending.namespace.clone(),
		series: pending.series.clone(),
		inserted,
	})
}

#[inline]
fn resolve_series(
	catalog: &Catalog,
	txn: &mut CommandTransaction,
	pending: &PendingSeriesInsert,
) -> Result<(Namespace, Series), ValueError> {
	let namespace = resolve_namespace(catalog, txn, &pending.namespace)?;
	let series = catalog
		.find_series_by_name(&mut Transaction::Command(txn), namespace.id(), &pending.series)?
		.ok_or_else(|| -> ValueError {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Series,
				namespace: pending.namespace.to_string(),
				name: pending.series.to_string(),
				fragment: Fragment::None,
			}
			.into()
		})?;
	Ok((namespace, series))
}

fn insert_series_rows(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	series: &Series,
	shape: &RowShape,
	columns: Vec<(FieldRef, ArrayRef)>,
	checked: Checked,
	metadata_by_partition: &mut HashMap<Partition, SeriesPartitionMetadata>,
	inserted_keys: &mut HashMap<Partition, Vec<u64>>,
) -> Result<u64, ValueError> {
	let catalog = writer.catalog;
	let rows = checked.keys.len();
	let key_index = key_column_index(series)?;
	let mut cast = [CastColumns::new(columns, rows)];
	intern_dictionary_columns(
		catalog,
		&mut Transaction::Command(txn),
		&series.columns,
		Some(&series.key),
		&mut cast,
	)?;
	let [cast] = cast;

	let key_column = series.key_column_data(checked.keys.clone());
	let mut built: Vec<_> = (0..rows).map(|_| shape.allocate_series()).collect();
	let mut views = Vec::with_capacity(series.columns.len());
	views.push(ColumnView::try_from(&key_column)?);
	for index in 0..series.columns.len() {
		if index != key_index {
			views.push(cast.view(index)?);
		}
	}
	shape.write_columns(&mut built, &views)?;
	let now = writer.now;
	let times = RowTime::new(
		&series.name,
		&series.time,
		shape,
		populator_index(&series.time, shape).map(|index| views[index].clone()),
	);

	let batch = series_batch_partitions(series, &cast, Some(&views[0]))?;
	resolve_partitions(
		&mut Transaction::Command(txn),
		ObjectId::Series(series.id),
		&batch.distinct,
		&mut HashMap::new(),
	)?;
	let assigned = assign_series_keys(
		catalog,
		&mut Transaction::Command(txn),
		series,
		&batch.rows,
		checked.keys.into_iter().map(Some).collect(),
		&checked.tags,
		metadata_by_partition,
		|_| Err(internal_error!("bulk insert into series {} kept a row without a key", series.name)),
	)?;
	for (row, &key) in assigned.keys.iter().enumerate() {
		inserted_keys.entry(batch.rows.get(row).copied().unwrap_or_default()).or_default().push(key);
	}
	for (row, builder) in built.iter_mut().enumerate() {
		stamp(builder, &times, row, now)?;
	}
	let written = write_series_rows(
		&mut Transaction::Command(txn),
		series,
		shape,
		SeriesRows {
			keys: assigned.storage,
			partitions: &batch.rows,
			rows: built,
		},
	)?;
	Ok(written.len() as u64)
}

fn renumber_series_rows(storage: StorageId, partition: Partition) -> Rewrite {
	Arc::new(move |deltas, at_base, at_latest| {
		let counter = |bytes: Option<&EncodedBytes>| -> Result<u64, ValueError> {
			Ok(match bytes {
				Some(bytes) => {
					decode_series_partition_metadata(EncodedPodRow::view(bytes))?.sequence_counter
				}
				None => 0,
			})
		};
		let base = counter(at_base)?;
		let gap = counter(at_latest)?.checked_sub(base).ok_or_else(|| {
			internal_error!(
				"series {:?} partition counter fell below the bulk's snapshot counter {}",
				storage,
				base
			)
		})?;
		if gap == 0 {
			return Ok(());
		}
		for delta in deltas.make_mut() {
			if let Delta::Set {
				key,
				..
			} = delta
			{
				match key {
					TaggedKey::SeriesRow(row) if row.storage == storage && row.sequence > base => {
						row.sequence += gap;
					}
					TaggedKey::PartitionedSeriesRow(row)
						if row.storage == storage
							&& row.partition == partition && row.sequence > base =>
					{
						row.sequence += gap;
					}
					_ => {}
				}
			}
		}
		Ok(())
	})
}
