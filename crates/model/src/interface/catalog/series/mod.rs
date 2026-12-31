// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::Iter;

use reifydb_codec::row::{pod::EncodedPodRow, shape::id::RowShapeId};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		sumtype::SumTypeId,
		value_type::{ValueType, field::FieldType},
	},
};
use serde::{Deserialize, Serialize};

use crate::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{buffer::SeriesId, object::NamespaceId},
		key::PrimaryKey,
		partition::PartitionColumn,
	},
	return_internal_error,
};

const SERIES_PARTITION_METADATA_WIDTH: usize = 48;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum TimestampPrecision {
	#[default]
	Millisecond = 0,
	Microsecond = 1,
	Nanosecond = 2,
	Second = 3,
}

impl TimestampPrecision {
	fn nanos(self) -> i64 {
		match self {
			TimestampPrecision::Second => 1_000_000_000,
			TimestampPrecision::Millisecond => 1_000_000,
			TimestampPrecision::Microsecond => 1_000,
			TimestampPrecision::Nanosecond => 1,
		}
	}

	fn first_key(self, nanos: i128) -> u64 {
		let unit = self.nanos() as i128;
		(nanos + unit - 1).div_euclid(unit).max(0) as u64
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SeriesKey {
	DateTime {
		column: String,
		precision: TimestampPrecision,
	},
	Integer {
		column: String,
	},
}

impl SeriesKey {
	pub fn column(&self) -> &str {
		match self {
			SeriesKey::DateTime {
				column,
				..
			} => column,
			SeriesKey::Integer {
				column,
			} => column,
		}
	}

	pub fn accepts(&self, value: &Value) -> bool {
		match self {
			SeriesKey::DateTime {
				..
			} => matches!(value, Value::DateTime(_)),
			SeriesKey::Integer {
				..
			} => matches!(
				value,
				Value::Int8(_)
					| Value::Int16(_) | Value::Int32(_) | Value::Int64(_)
					| Value::Int128(_) | Value::Uint8(_)
					| Value::Uint16(_) | Value::Uint32(_)
					| Value::Uint64(_) | Value::Uint128(_)
			),
		}
	}

	pub fn first_key_from(&self, value: Value) -> Option<u64> {
		match (self, value) {
			(
				SeriesKey::DateTime {
					precision,
					..
				},
				Value::DateTime(at),
			) => Some(precision.first_key(at.to_nanos() as i128)),
			(_, value) if self.accepts(&value) => self.key_to_u64(value),
			_ => None,
		}
	}

	pub fn first_key_after(&self, value: Value) -> Option<u64> {
		match (self, value) {
			(
				SeriesKey::DateTime {
					precision,
					..
				},
				Value::DateTime(at),
			) => Some(precision.first_key(at.to_nanos() as i128 + 1)),
			(_, value) if self.accepts(&value) => self.key_to_u64(value)?.checked_add(1),
			_ => None,
		}
	}

	pub fn key_to_u64(&self, value: Value) -> Option<u64> {
		match value {
			Value::Int8(v) => u64::try_from(v).ok(),
			Value::Int16(v) => u64::try_from(v).ok(),
			Value::Int32(v) => u64::try_from(v).ok(),
			Value::Int64(v) => u64::try_from(v).ok(),
			Value::Int128(v) => u64::try_from(v).ok(),
			Value::Uint8(v) => Some(v as u64),
			Value::Uint16(v) => Some(v as u64),
			Value::Uint32(v) => Some(v as u64),
			Value::Uint64(v) => Some(v),
			Value::Uint128(v) => u64::try_from(v).ok(),
			Value::DateTime(dt) => self.datetime_key(dt),
			_ => None,
		}
	}

	fn datetime_key(&self, datetime: DateTime) -> Option<u64> {
		let nanos = datetime.to_nanos();
		match self {
			SeriesKey::DateTime {
				precision,
				..
			} => u64::try_from(nanos.div_euclid(precision.nanos())).ok(),
			_ => u64::try_from(nanos).ok(),
		}
	}

	pub fn key_from_u64(&self, v: u64, key_type: Option<ValueType>) -> Value {
		match key_type.as_ref() {
			Some(ValueType::Int8) => Value::Int8(v as i8),
			Some(ValueType::Int16) => Value::Int16(v as i16),
			Some(ValueType::Int32) => Value::Int32(v as i32),
			Some(ValueType::Int64) => Value::Int64(v as i64),
			Some(ValueType::Uint8) => Value::Uint8(v as u8),
			Some(ValueType::Uint16) => Value::Uint16(v as u16),
			Some(ValueType::Uint32) => Value::Uint32(v as u32),
			Some(ValueType::Uint64) => Value::Uint64(v),
			Some(ValueType::Uint128) => Value::Uint128(v as u128),
			Some(ValueType::Int128) => Value::Int128(v as i128),
			Some(ValueType::DateTime) => {
				let nanos: i128 = match self {
					SeriesKey::DateTime {
						precision,
						..
					} => v as i128 * precision.nanos() as i128,
					_ => v as i128,
				};
				Value::DateTime(DateTime::from_nanos(
					i64::try_from(nanos).expect("series key past the datetime range"),
				))
			}
			_ => Value::Uint64(v),
		}
	}

	pub fn decode(key_kind: u8, precision_raw: u8, column: String) -> Self {
		match key_kind {
			1 => SeriesKey::Integer {
				column,
			},
			_ => {
				let precision = match precision_raw {
					1 => TimestampPrecision::Microsecond,
					2 => TimestampPrecision::Nanosecond,
					3 => TimestampPrecision::Second,
					_ => TimestampPrecision::Millisecond,
				};
				SeriesKey::DateTime {
					column,
					precision,
				}
			}
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Series {
	pub id: SeriesId,
	pub namespace: NamespaceId,
	pub name: String,
	pub columns: Vec<Column>,
	pub row_shape: RowShapeId,
	pub tag: Option<SumTypeId>,
	pub key: SeriesKey,
	pub primary_key: Option<PrimaryKey>,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
	pub encoding: Option<SeriesEncoding>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeriesEncoding {
	pub name: String,
	pub config: Vec<u8>,
}

impl Series {
	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn key_column_type(&self) -> Option<ValueType> {
		let key_col_name = self.key.column();
		self.columns.iter().find(|c| c.name == key_col_name).map(|c| c.constraint.get_type())
	}

	pub fn key_to_u64(&self, value: Value) -> Option<u64> {
		self.key.key_to_u64(value)
	}

	pub fn key_from_u64(&self, v: u64) -> Value {
		self.key.key_from_u64(v, self.key_column_type())
	}

	pub fn key_field(&self) -> (String, FieldType) {
		let key_column = self.columns.iter().find(|c| c.name == self.key.column());
		(
			self.key.column().to_string(),
			declared_field(
				key_column.map_or(ValueType::Uint64, |c| c.constraint.get_type()),
				key_column.is_some_and(|c| c.constraint.is_optional()),
			),
		)
	}

	pub fn tag_field(&self) -> Option<(String, FieldType)> {
		let sumtype = self.tag?;
		let field_type = FieldType {
			sumtype: Some(sumtype),
			..FieldType::from(ValueType::Uint8)
		};
		Some(("tag".to_string(), field_type))
	}

	pub fn data_columns(&self) -> DataColumns<'_> {
		let key_column = self.key.column().to_string();
		DataColumns {
			columns: self.columns.iter(),
			key_column,
		}
	}

	pub fn encoding_user_fields(&self) -> Vec<(String, FieldType)> {
		let mut fields = vec![self.key_field()];
		if self.tag.is_some() {
			fields.push((
				"tag".to_string(),
				FieldType {
					value_type: ValueType::Uint8,
					optional: false,
					bytes_max: None,
					dictionary_id: None,
					sumtype: None,
					none_only: false,
				},
			));
		}
		for column in self.data_columns() {
			let optional = column.constraint.is_optional();
			fields.push((
				column.name.clone(),
				match column.dictionary_id {
					Some(id) => FieldType {
						value_type: ValueType::DictionaryId(
							column.decoded_type().unwrap_or_else(|error| {
								panic!(
									"dictionary column {} cannot be laid out: {error}",
									column.name
								)
							}),
						),
						optional,
						bytes_max: None,
						dictionary_id: Some(id),
						sumtype: None,
						none_only: false,
					},
					None => declared_field(column.constraint.get_type(), optional),
				},
			));
		}
		fields
	}
}

fn declared_field(value_type: ValueType, optional: bool) -> FieldType {
	FieldType {
		value_type,
		optional,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeriesPartitionMetadata {
	pub row_count: u64,
	pub oldest_key: u64,
	pub newest_key: u64,
	pub last_write_at: DateTime,
	pub dirty_from_key: u64,
	pub dirty_to_key: u64,
}

impl SeriesPartitionMetadata {
	pub fn new() -> Self {
		Self {
			row_count: 0,
			oldest_key: 0,
			newest_key: 0,
			last_write_at: DateTime::default(),
			dirty_from_key: u64::MAX,
			dirty_to_key: 0,
		}
	}
}

impl Default for SeriesPartitionMetadata {
	fn default() -> Self {
		Self::new()
	}
}

pub fn encode_series_partition_metadata(metadata: &SeriesPartitionMetadata) -> EncodedPodRow {
	let mut bytes = Vec::with_capacity(SERIES_PARTITION_METADATA_WIDTH);
	bytes.extend_from_slice(&metadata.row_count.to_be_bytes());
	bytes.extend_from_slice(&metadata.oldest_key.to_be_bytes());
	bytes.extend_from_slice(&metadata.newest_key.to_be_bytes());
	bytes.extend_from_slice(&metadata.last_write_at.to_order().to_be_bytes());
	bytes.extend_from_slice(&metadata.dirty_from_key.to_be_bytes());
	bytes.extend_from_slice(&metadata.dirty_to_key.to_be_bytes());
	EncodedPodRow::new(&bytes)
}

pub fn decode_series_partition_metadata(row: &EncodedPodRow) -> Result<SeriesPartitionMetadata, ValueError> {
	let bytes = row.body();
	if bytes.len() != SERIES_PARTITION_METADATA_WIDTH {
		return_internal_error!(
			"Series partition metadata is {} bytes wide, expected {}. This indicates a corrupt metadata row.",
			bytes.len(),
			SERIES_PARTITION_METADATA_WIDTH
		)
	}
	Ok(SeriesPartitionMetadata {
		row_count: u64::from_be_bytes(bytes[0..8].try_into().unwrap()),
		oldest_key: u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
		newest_key: u64::from_be_bytes(bytes[16..24].try_into().unwrap()),
		last_write_at: DateTime::from_order(u64::from_be_bytes(bytes[24..32].try_into().unwrap())),
		dirty_from_key: u64::from_be_bytes(bytes[32..40].try_into().unwrap()),
		dirty_to_key: u64::from_be_bytes(bytes[40..48].try_into().unwrap()),
	})
}

pub struct DataColumns<'series> {
	columns: Iter<'series, Column>,
	key_column: String,
}

impl<'series> Iterator for DataColumns<'series> {
	type Item = &'series Column;

	fn next(&mut self) -> Option<&'series Column> {
		self.columns.find(|column| column.name != self.key_column)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.columns.size_hint();
		(0, upper)
	}
}

#[cfg(test)]
mod tests;
