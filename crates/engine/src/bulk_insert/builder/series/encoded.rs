// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::{
	bytes::{EncodedRowBuilder, RowBuilder},
	series::EncodedSeriesRowBuilder,
};
use reifydb_core::{
	interface::catalog::{policy::PolicyTargetType, series::SeriesPartitionMetadata},
	internal_error,
};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	bulk_insert::builder::{
		checks::{has_write_policies, stamp},
		series::SeriesInsert,
	},
	transaction::operation::series::{SeriesRows, write_series_rows},
	vm::instruction::dml::{coerce::key_out_of_range, series_insert::keys::assign_series_keys, time::RowTime},
};

impl SeriesInsert<'_> {
	pub(crate) fn insert_encoded(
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
			return Err(internal_error!(
				"encoded insert into {} refused: the series is partitioned",
				series.name
			));
		}
		if series.tag.is_some() || self.sumtype.is_some() {
			return Err(internal_error!(
				"encoded insert into {} refused: the series is tagged",
				series.name
			));
		}
		if has_write_policies(self.writer, txn, self.namespace, &series.name, PolicyTargetType::Series)? {
			return Err(internal_error!(
				"encoded insert into {} refused: insert policies apply",
				series.name
			));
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
				return Err(internal_error!(
					"encoded insert into {}: row {} has no key",
					series.name,
					index
				));
			}
			let value = shape.get_value(builder.as_slice(), 0);
			let key = series
				.key
				.key_to_u64(value.clone())
				.ok_or_else(|| key_out_of_range(&series.key, &value))?;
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
}
