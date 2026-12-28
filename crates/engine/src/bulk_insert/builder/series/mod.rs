// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod encoded;

use std::collections::HashMap;

use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	interface::catalog::{
		namespace::Namespace,
		object::ObjectId,
		policy::PolicyTargetType,
		series::{Series, SeriesPartitionMetadata},
		sumtype::SumType,
	},
	internal_error,
};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::partition::Partition};

use crate::{
	bulk_insert::{
		SeriesInsertResult,
		builder::{
			Writer,
			checks::{Checked, Checks, check_rows, enforce_write_policies, key_column_index, stamp},
			table::resolve_namespace,
		},
		storage::series::PendingSeriesInsert,
		validation::{CoercedRows, coerce_rows},
	},
	partition::register,
	transaction::operation::series::{SeriesRows, write_series_rows},
	vm::instruction::dml::{
		columns::{intern_dictionary_columns, sumtype_variant_tags},
		series_insert::{
			keys::{assign_series_keys, series_row_partitions},
			metadata::write_inserted_series_metadata,
		},
		time::RowTime,
	},
};

struct SeriesInsert<'a> {
	writer: &'a Writer<'a>,
	namespace: &'a Namespace,
	series: &'a Series,
	shape: &'a RegisteredRowShape,
	sumtype: &'a Option<SumType>,
}

#[derive(Default)]
struct InsertedSeries {
	rows: u64,
	metadata_by_partition: HashMap<Partition, SeriesPartitionMetadata>,
}

pub(crate) fn execute_series_insert(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending: &PendingSeriesInsert,
) -> Result<SeriesInsertResult, ValueError> {
	let (namespace, series) = resolve_series(writer.catalog, txn, pending)?;
	let mut transaction = Transaction::Command(txn);
	let shape = writer.catalog.find_series_shape(&mut transaction, &series)?;
	let sumtype = load_sumtype(writer.catalog, &mut transaction, &series)?;
	let insert = SeriesInsert {
		writer,
		namespace: &namespace,
		series: &series,
		shape: &shape,
		sumtype: &sumtype,
	};
	let coerced = insert.coerce(pending)?;
	let mut inserted = insert.insert_rows(txn, coerced)?;
	inserted.rows += insert.insert_encoded(
		txn,
		&pending.encoded,
		&mut inserted.metadata_by_partition,
	)?;
	let rows = inserted.rows;
	insert.write_metadata(txn, inserted)?;
	let result = build_result(pending, rows);
	Ok(result)
}

impl SeriesInsert<'_> {
	fn coerce(&self, pending: &PendingSeriesInsert) -> Result<CoercedRows, ValueError> {
		let series = self.series;
		coerce_rows(&pending.rows, &series.columns, self.sumtype.is_some(), &series.name, &self.writer.coercer)
	}

	fn insert_rows(
		&self,
		transaction: &mut CommandTransaction,
		coerced: CoercedRows,
	) -> Result<InsertedSeries, ValueError> {
		let mut inserted = InsertedSeries::default();
		if coerced.rows.is_empty() {
			return Ok(inserted);
		}
		let checked = self.check(transaction, coerced)?;
		let rows = insert_series_rows(
			self.writer,
			transaction,
			self.series,
			self.shape,
			checked,
			&mut inserted.metadata_by_partition,
		)?;
		inserted.rows = rows;
		Ok(inserted)
	}

	fn check(&self, transaction: &mut CommandTransaction, coerced: CoercedRows) -> Result<Checked, ValueError> {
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
		check_rows(&checks, coerced)
	}

	fn write_metadata(
		&self,
		transaction: &mut CommandTransaction,
		inserted: InsertedSeries,
	) -> Result<(), ValueError> {
		write_inserted_series_metadata(
			self.writer.catalog,
			&mut Transaction::Command(transaction),
			self.series,
			inserted.metadata_by_partition,
			self.writer.now,
		)
	}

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
	shape: &RegisteredRowShape,
	checked: Checked,
	metadata_by_partition: &mut HashMap<Partition, SeriesPartitionMetadata>,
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
		shape.set_values(&mut builder, &values)?;
		built.push(builder);
	}
	let now = writer.now;
	let times = RowTime::new(&series.name, &series.time, shape);

	let batch = series_row_partitions(catalog, &mut Transaction::Command(txn), series, &cast, Some(&keys))?;
	for partition in &batch.distinct {
		register(&mut Transaction::Command(txn), ObjectId::Series(series.id), partition.clone())?;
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
