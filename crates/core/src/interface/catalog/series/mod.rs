// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::wide_int_array::wide_at,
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
	},
	return_internal_error,
};

const SERIES_PARTITION_METADATA_WIDTH: usize = 56;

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
			} => u64::try_from(match precision {
				TimestampPrecision::Second => nanos.div_euclid(1_000_000_000),
				TimestampPrecision::Millisecond => nanos.div_euclid(1_000_000),
				TimestampPrecision::Microsecond => nanos.div_euclid(1_000),
				TimestampPrecision::Nanosecond => nanos,
			})
			.ok(),
			_ => u64::try_from(nanos).ok(),
		}
	}

	pub fn keys_to_u64(&self, view: &ColumnView<'_>) -> Vec<Option<u64>> {
		let nulls = view.logical_nulls();
		(0..view.len())
			.map(|row| {
				if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
					return None;
				}
				match &view.data {
					ViewData::Int8(array) => u64::try_from(array.value(row)).ok(),
					ViewData::Int16(array) => u64::try_from(array.value(row)).ok(),
					ViewData::Int32(array) => u64::try_from(array.value(row)).ok(),
					ViewData::Int64(array) => u64::try_from(array.value(row)).ok(),
					ViewData::Int128(array) => {
						wide_at::<i128>(array, row).and_then(|v| u64::try_from(v).ok())
					}
					ViewData::Uint8(array) => Some(array.value(row) as u64),
					ViewData::Uint16(array) => Some(array.value(row) as u64),
					ViewData::Uint32(array) => Some(array.value(row) as u64),
					ViewData::Uint64(array) => Some(array.value(row)),
					ViewData::Uint128(array) => {
						wide_at::<u128>(array, row).and_then(|v| u64::try_from(v).ok())
					}
					ViewData::DateTime(array) => {
						self.datetime_key(DateTime::from_nanos(array.value(row)))
					}
					_ => None,
				}
			})
			.collect()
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
					} => match precision {
						TimestampPrecision::Second => v as i128 * 1_000_000_000,
						TimestampPrecision::Millisecond => v as i128 * 1_000_000,
						TimestampPrecision::Microsecond => v as i128 * 1_000,
						TimestampPrecision::Nanosecond => v as i128,
					},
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
	pub tag: Option<SumTypeId>,
	pub key: SeriesKey,
	pub primary_key: Option<PrimaryKey>,
	pub partition_by: Vec<String>,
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
		(
			self.key.column().to_string(),
			declared_field(self.key_column_type().unwrap_or(ValueType::Uint64)),
		)
	}

	pub fn data_columns(&self) -> impl Iterator<Item = &Column> {
		let key_column = self.key.column().to_string();
		self.columns.iter().filter(move |c| c.name != key_column)
	}

	pub fn encoding_user_fields(&self) -> Vec<(String, FieldType)> {
		let mut fields = vec![self.key_field()];
		if self.tag.is_some() {
			fields.push((
				"tag".to_string(),
				FieldType {
					value_type: Some(ValueType::Uint8),
					..FieldType::default()
				},
			));
		}
		for column in self.data_columns() {
			let declared = column.constraint.get_type();
			fields.push((
				column.name.clone(),
				match column.dictionary_id {
					Some(id) => FieldType {
						value_type: Some(match declared {
							ValueType::Option(_) => ValueType::Option(Box::new(ValueType::DictionaryId)),
							_ => ValueType::DictionaryId,
						}),
						dictionary_id: Some(id),
						..FieldType::default()
					},
					None => declared_field(declared),
				},
			));
		}
		fields
	}
}

fn declared_field(declared: ValueType) -> FieldType {
	match declared {
		ValueType::Option(inner) => {
			let inner = declared_field(*inner);
			FieldType {
				value_type: inner.value_type.map(|value_type| match value_type {
					ValueType::Option(_) => value_type,
					value_type => ValueType::Option(Box::new(value_type)),
				}),
				..inner
			}
		}
		ValueType::Tuple(_) => FieldType {
			value_type: Some(ValueType::Any),
			..FieldType::default()
		},
		declared @ (ValueType::List(_) | ValueType::Record(_)) => FieldType {
			value_type: Some(declared.clone()),
			declared_type: Some(declared),
			..FieldType::default()
		},
		declared => FieldType {
			value_type: Some(declared),
			..FieldType::default()
		},
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeriesPartitionMetadata {
	pub row_count: u64,
	pub oldest_key: u64,
	pub newest_key: u64,
	pub sequence_counter: u64,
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
			sequence_counter: 0,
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
	bytes.extend_from_slice(&metadata.sequence_counter.to_be_bytes());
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
		sequence_counter: u64::from_be_bytes(bytes[24..32].try_into().unwrap()),
		last_write_at: DateTime::from_order(u64::from_be_bytes(bytes[32..40].try_into().unwrap())),
		dirty_from_key: u64::from_be_bytes(bytes[40..48].try_into().unwrap()),
		dirty_to_key: u64::from_be_bytes(bytes[48..56].try_into().unwrap()),
	})
}

#[cfg(test)]
mod tests;
