// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{error::diagnostic::internal::internal, interface::catalog::storage::StorageId};
use reifydb_value::{error, error::ValueError};
use rusqlite::{Error as SqliteError, Row, ToSql};

use crate::tier::persistent::sqlite::{
	entry::SqliteSchema,
	schema::{
		KeyColumn, partitioned_ident_of, partitioned_key_for, partitioned_series_ident_of,
		partitioned_series_key_for, row_ident_of, row_key_for, row_to_sql, series_ident_of, series_key_for,
	},
	series_key::SqliteColumns,
};

pub(crate) fn push_key_params(
	schema: SqliteSchema,
	key: &[u8],
	boxed: &mut Vec<Box<dyn ToSql>>,
) -> Result<(), ValueError> {
	match schema {
		SqliteSchema::Blob => {
			boxed.push(Box::new(key.to_vec()));
		}
		SqliteSchema::Row => {
			let ident = row_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a row-schema table received a key that does not decode as a RowKey"
						.to_string()
				))
			})?;
			boxed.push(Box::new(row_to_sql(ident.row().0)));
		}
		SqliteSchema::Partitioned => {
			let ident = partitioned_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a partitioned-schema table received a key that does not decode as a \
					 PartitionedRowKey"
						.to_string()
				))
			})?;
			boxed.push(Box::new(ident.partition.0.as_bytes().to_vec()));
			boxed.push(Box::new(row_to_sql(ident.row().0)));
		}
		SqliteSchema::Series => {
			let ident = series_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a series-schema table received a key that does not decode as a \
					 SeriesRowKey"
						.to_string()
				))
			})?;
			let columns = ident.to_sql_columns();
			boxed.push(Box::new(columns.variant_tag));
			boxed.push(Box::new(columns.key));
			boxed.push(Box::new(columns.sequence));
		}
		SqliteSchema::PartitionedSeries => {
			let ident = partitioned_series_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a partitioned-series-schema table received a key that does not decode \
					 as a PartitionedSeriesRowKey"
						.to_string()
				))
			})?;
			let columns = ident.to_sql_columns();
			boxed.push(Box::new(columns.partition));
			boxed.push(Box::new(columns.variant_tag));
			boxed.push(Box::new(columns.key));
			boxed.push(Box::new(columns.sequence));
		}
	}
	Ok(())
}

pub(crate) enum ReturnedKey {
	Blob(Vec<u8>),
	Row(i64),
	Partitioned(Vec<u8>, i64),
	Series(i64, i64, i64),
	PartitionedSeries(Vec<u8>, i64, i64, i64),
}

impl ReturnedKey {
	pub(crate) fn into_encoded_key(self, storage: Option<StorageId>) -> EncodedKey {
		match self {
			ReturnedKey::Blob(bytes) => EncodedKey::new(bytes),
			ReturnedKey::Row(row) => row_key_for(
				storage.expect("a row-schema table's entry kind always carries a storage id"),
				row,
			),
			ReturnedKey::Partitioned(partition, row) => partitioned_key_for(
				storage.expect("a partitioned-schema table's entry kind always carries a storage id"),
				&partition,
				row,
			),
			ReturnedKey::Series(variant_tag, key, sequence) => series_key_for(
				storage.expect("a series-schema table's entry kind always carries a storage id"),
				variant_tag,
				key,
				sequence,
			),
			ReturnedKey::PartitionedSeries(partition, variant_tag, key, sequence) => {
				partitioned_series_key_for(
					storage.expect(
						"a partitioned-series-schema table's entry kind always carries a \
						 storage id",
					),
					partition,
					variant_tag,
					key,
					sequence,
				)
			}
		}
	}
}

pub(crate) fn key_column_values(schema: SqliteSchema, key: &[u8]) -> Option<Vec<KeyColumn>> {
	match schema {
		SqliteSchema::Blob => None,
		SqliteSchema::Row => row_ident_of(key).map(|ident| vec![KeyColumn::Int(row_to_sql(ident.row().0))]),
		SqliteSchema::Partitioned => partitioned_ident_of(key).map(|ident| {
			vec![
				KeyColumn::Bytes(ident.partition.0.as_bytes().to_vec()),
				KeyColumn::Int(row_to_sql(ident.row().0)),
			]
		}),
		SqliteSchema::Series => series_ident_of(key).map(|ident| {
			let columns = ident.to_sql_columns();
			vec![
				KeyColumn::Int(columns.variant_tag),
				KeyColumn::Int(columns.key),
				KeyColumn::Int(columns.sequence),
			]
		}),
		SqliteSchema::PartitionedSeries => partitioned_series_ident_of(key).map(|ident| {
			let columns = ident.to_sql_columns();
			vec![
				KeyColumn::Bytes(columns.partition),
				KeyColumn::Int(columns.variant_tag),
				KeyColumn::Int(columns.key),
				KeyColumn::Int(columns.sequence),
			]
		}),
	}
}

pub(crate) fn read_returned_key(schema: SqliteSchema, row: &Row) -> Result<ReturnedKey, SqliteError> {
	match schema {
		SqliteSchema::Blob => Ok(ReturnedKey::Blob(row.get::<_, Vec<u8>>(0)?)),
		SqliteSchema::Row => Ok(ReturnedKey::Row(row.get::<_, i64>(0)?)),
		SqliteSchema::Partitioned => Ok(ReturnedKey::Partitioned(row.get(0)?, row.get(1)?)),
		SqliteSchema::Series => Ok(ReturnedKey::Series(row.get(0)?, row.get(1)?, row.get(2)?)),
		SqliteSchema::PartitionedSeries => {
			Ok(ReturnedKey::PartitionedSeries(row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
		}
	}
}
