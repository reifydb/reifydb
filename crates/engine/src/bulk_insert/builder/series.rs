// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_codec::row::{
	bytes::{EncodedBytes, EncodedRowBuilder, RowBuilder},
	pod::EncodedPodRow,
	series::EncodedSeriesRowBuilder,
	shape::RowShape,
};
use reifydb_core::{
	delta::Delta,
	interface::catalog::{
		namespace::Namespace,
		object::ObjectId,
		policy::PolicyTargetType,
		series::{Series, SeriesPartitionMetadata, decode_series_partition_metadata},
		storage::StorageId,
		sumtype::SumType,
	},
	internal_error,
	key::{any::TaggedKey, series::SeriesPartitionMetadataKey},
};
use reifydb_transaction::{
	multi::transaction::write::Rewrite,
	transaction::{Transaction, command::CommandTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::partition::Partition};

use crate::{
	bulk_insert::{
		SeriesInsertResult,
		builder::{
			ValidationMode, Writer,
			checks::{Checked, Checks, check_rows, enforce_write_policies, has_write_policies, key_column_index, stamp},
			table::resolve_namespace,
		},
		storage::series::PendingSeriesInsert,
		validation::{CoercedRows, coerce_rows},
	},
	partition::register,
	transaction::operation::series::{SeriesRows, write_series_rows},
	vm::instruction::dml::{
		coerce::key_out_of_range,
		columns::{intern_dictionary_columns, sumtype_variant_tags},
		series_insert::{
			keys::{assign_series_keys, series_row_partitions},
			metadata::write_inserted_series_metadata,
		},
		time::RowTime,
	},
};

type MetadataUpdate = (Partition, SeriesPartitionMetadata, Vec<u64>);

struct SeriesInsert<'a> {
	writer: &'a Writer<'a>,
	namespace: &'a Namespace,
	series: &'a Series,
	shape: &'a RowShape,
	sumtype: &'a Option<SumType>,
}

#[derive(Default)]
struct InsertedSeries {
	rows: u64,
	metadata_by_partition: HashMap<Partition, SeriesPartitionMetadata>,
	keys_by_partition: HashMap<Partition, Vec<u64>>,
}

pub(crate) fn execute_series_insert<V: ValidationMode>(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending: &PendingSeriesInsert,
) -> Result<SeriesInsertResult, ValueError> {
	let (namespace, series) = resolve_series(writer.catalog, txn, pending)?;
	let mut transaction = Transaction::Command(txn);
	let shape = writer.catalog.get_or_create_series_shape(&mut transaction, &series)?;
	let sumtype = load_sumtype(writer.catalog, &mut transaction, &series)?;
	let insert = SeriesInsert {
		writer,
		namespace: &namespace,
		series: &series,
		shape: &shape,
		sumtype: &sumtype,
	};
	let coerced = insert.coerce(pending)?;
	let mut inserted = insert.insert_rows::<V>(txn, coerced)?;
	inserted.rows += insert.insert_encoded(
		txn,
		&pending.encoded,
		&mut inserted.metadata_by_partition,
		&mut inserted.keys_by_partition,
	)?;
	let rows = inserted.rows;
	insert.write_metadata::<V>(txn, inserted)?;
	let result = build_result(pending, rows);
	Ok(result)
}

impl SeriesInsert<'_> {
	fn insert_encoded(
		&self,
		txn: &mut CommandTransaction,
		rows: &[EncodedRowBuilder],
		metadata_by_partition: &mut HashMap<Partition, SeriesPartitionMetadata>,
		inserted_keys: &mut HashMap<Partition, Vec<u64>>,
	) -> Result<u64, ValueError> {
		if rows.is_empty() {
			return Ok(0);
		}
		let series = self.series;
		let shape = self.shape;
		if let Some(column) = series.columns.iter().find(|c| c.dictionary_id.is_some()) {
			return Err(internal_error!(
				"encoded insert into {} refused: column {} needs a dictionary",
				series.name,
				column.name
			));
		}
		if !series.partition_by.is_empty() {
			return Err(internal_error!("encoded insert into {} refused: the series is partitioned", series.name));
		}
		if series.tag.is_some() || self.sumtype.is_some() {
			return Err(internal_error!("encoded insert into {} refused: the series is tagged", series.name));
		}
		if has_write_policies(self.writer, txn, self.namespace, &series.name, PolicyTargetType::Series)? {
			return Err(internal_error!("encoded insert into {} refused: insert policies apply", series.name));
		}
		let fingerprint = shape.fingerprint();
		let mut built = Vec::with_capacity(rows.len());
		let mut keys = Vec::with_capacity(rows.len());
		for (index, row) in rows.iter().enumerate() {
			let builder = EncodedSeriesRowBuilder::wrap(row.clone());
			if builder.fingerprint() != fingerprint {
				return Err(internal_error!(
					"encoded insert into {}: row {} was built for another shape",
					series.name,
					index
				));
			}
			if !shape.is_defined(builder.as_slice(), 0) {
				return Err(internal_error!("encoded insert into {}: row {} has no key", series.name, index));
			}
			let value = shape.get_value(builder.as_slice(), 0);
			let key = series.key.key_to_u64(value.clone()).ok_or_else(|| key_out_of_range(&series.key, &value))?;
			keys.push(Some(key));
			built.push(builder);
		}
		let tags = vec![None; keys.len()];
		let assigned = assign_series_keys(
			self.writer.catalog,
			&mut Transaction::Command(txn),
			series,
			&[],
			keys,
			&tags,
			metadata_by_partition,
			|_| Err(internal_error!("encoded insert into series {} kept a row without a key", series.name)),
		)?;
		inserted_keys.entry(Partition::default()).or_default().extend(assigned.keys.iter().copied());
		let times = RowTime::new(&series.name, &series.time, shape);
		for builder in built.iter_mut() {
			stamp(builder, &times, self.writer.now)?;
		}
		let written = write_series_rows(
			&mut Transaction::Command(txn),
			series,
			shape,
			SeriesRows {
				keys: assigned.storage,
				partitions: &[],
				rows: built,
			},
		)?;
		Ok(written.len() as u64)
	}

	fn coerce(&self, pending: &PendingSeriesInsert) -> Result<CoercedRows, ValueError> {
		let series = self.series;
		coerce_rows(&pending.rows, &series.columns, self.sumtype.is_some(), &series.name, &self.writer.coercer)
	}

	fn insert_rows<V>(
		&self,
		transaction: &mut CommandTransaction,
		coerced: CoercedRows,
	) -> Result<InsertedSeries, ValueError>
	where
		V: ValidationMode,
	{
		let mut inserted = InsertedSeries::default();
		if coerced.rows.is_empty() {
			return Ok(inserted);
		}
		let checked = self.check::<V>(transaction, coerced)?;
		let rows = insert_series_rows(
			self.writer,
			transaction,
			self.series,
			self.shape,
			checked,
			&mut inserted.metadata_by_partition,
			&mut inserted.keys_by_partition,
		)?;
		inserted.rows = rows;
		Ok(inserted)
	}

	fn check<V>(&self, transaction: &mut CommandTransaction, coerced: CoercedRows) -> Result<Checked, ValueError>
	where
		V: ValidationMode,
	{
		let series = self.series;
		enforce_write_policies(
			self.writer,
			transaction,
			self.namespace,
			&series.name,
			PolicyTargetType::Series,
			&series.columns,
			&coerced.rows,
		)?;
		let variant_tags = sumtype_variant_tags(
			self.writer.catalog,
			&mut Transaction::Command(transaction),
			&series.columns,
		)?;
		let checks = Checks {
			namespace: self.namespace.name(),
			name: &series.name,
			columns: &series.columns,
			auto_increment: false,
			series: Some(series),
			sumtype: self.sumtype.as_ref(),
			time: &series.time,
			variant_tags: &variant_tags,
		};
		check_rows::<V>(&checks, coerced)
	}

	fn write_metadata<V>(
		&self,
		transaction: &mut CommandTransaction,
		inserted: InsertedSeries,
	) -> Result<(), ValueError>
	where
		V: ValidationMode,
	{
		let updates = inserted.into_updates();
		let partitions = list_partitions(&updates);
		self.write_updates::<V>(transaction, updates)?;
		self.renumber_partitions::<V>(transaction, &partitions)
	}

	fn write_updates<V>(
		&self,
		transaction: &mut CommandTransaction,
		updates: Vec<MetadataUpdate>,
	) -> Result<(), ValueError>
	where
		V: ValidationMode,
	{
		write_inserted_series_metadata(
			self.writer.catalog,
			&mut Transaction::Command(transaction),
			self.series,
			updates,
			self.writer.now,
			V::VALIDATED && self.series.partition_by.is_empty(),
		)
	}

	fn renumber_partitions<V>(
		&self,
		transaction: &mut CommandTransaction,
		partitions: &[Partition],
	) -> Result<(), ValueError>
	where
		V: ValidationMode,
	{
		if V::VALIDATED {
			return Ok(());
		}
		if self.is_partitioned() {
			return Ok(());
		}
		for partition in partitions {
			self.renumber_partition(transaction, *partition)?;
		}
		Ok(())
	}

	fn is_partitioned(&self) -> bool {
		!self.series.partition_by.is_empty()
	}

	fn renumber_partition(
		&self,
		transaction: &mut CommandTransaction,
		partition: Partition,
	) -> Result<(), ValueError> {
		let metadata = SeriesPartitionMetadataKey::new(self.series.id, partition);
		let key = TaggedKey::from(metadata);
		let storage = StorageId::series(self.series.id);
		let rewrite = renumber_series_rows(storage, partition);
		transaction.rewrite_on(&key, rewrite)
	}
}

impl InsertedSeries {
	fn into_updates(mut self) -> Vec<MetadataUpdate> {
		self.metadata_by_partition
			.into_iter()
			.map(|(partition, metadata)| {
				let keys = self.keys_by_partition.remove(&partition).unwrap_or_default();
				(partition, metadata, keys)
			})
			.collect()
	}
}

fn list_partitions(updates: &[MetadataUpdate]) -> Vec<Partition> {
	updates.iter().map(|(partition, _, _)| *partition).collect()
}

fn load_sumtype(
	catalog: &Catalog,
	transaction: &mut Transaction<'_>,
	series: &Series,
) -> Result<Option<SumType>, ValueError> {
	series.tag.map(|id| catalog.get_sumtype(transaction, id)).transpose()
}

fn build_result(pending: &PendingSeriesInsert, inserted: u64) -> SeriesInsertResult {
	SeriesInsertResult {
		namespace: pending.namespace.clone(),
		series: pending.series.clone(),
		inserted,
	}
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
	checked: Checked,
	metadata_by_partition: &mut HashMap<Partition, SeriesPartitionMetadata>,
	inserted_keys: &mut HashMap<Partition, Vec<u64>>,
) -> Result<u64, ValueError> {
	let catalog = writer.catalog;
	let Checked {
		mut cast,
		keys,
		tags,
	} = checked;
	let key_index = key_column_index(series)?;
	intern_dictionary_columns(
		catalog,
		&mut Transaction::Command(txn),
		&series.columns,
		Some(&series.key),
		&mut cast,
	)?;
	let mut built = Vec::with_capacity(keys.len());
	for (row, &key) in keys.iter().enumerate() {
		let mut values = Vec::with_capacity(series.columns.len());
		values.push(series.key_from_u64(key));
		values.extend(cast
			.row(row)
			.iter()
			.enumerate()
			.filter(|(index, _)| *index != key_index)
			.map(|(_, value)| value.clone()));
		let mut builder = shape.allocate_series();
		shape.set_values(&mut builder, &values);
		built.push(builder);
	}
	let now = writer.now;
	let times = RowTime::new(&series.name, &series.time, shape);

	let batch = series_row_partitions(series, &cast, Some(&keys))?;
	for (partition, values) in &batch.distinct {
		register(&mut Transaction::Command(txn), ObjectId::Series(series.id), *partition, values)?;
	}
	let assigned = assign_series_keys(
		catalog,
		&mut Transaction::Command(txn),
		series,
		&batch.rows,
		keys.into_iter().map(Some).collect(),
		&tags,
		metadata_by_partition,
		|_| Err(internal_error!("bulk insert into series {} kept a row without a key", series.name)),
	)?;
	for (row, &key) in assigned.keys.iter().enumerate() {
		inserted_keys.entry(batch.rows.get(row).copied().unwrap_or_default()).or_default().push(key);
	}
	for builder in built.iter_mut() {
		stamp(builder, &times, now)?;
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
