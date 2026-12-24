// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{Row, RowOverlayIndex, RowSlot};
use reifydb_model::internal_error;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		decimal::unscaled::DECIMAL128_MAX_PRECISION,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::{
	ArrayRef, IntoArray,
	arrays::{
		BoolArray, DecimalArray, FixedSizeListArray, PrimitiveArray, StructArray, TemporalArray,
		VarBinViewArray,
	},
	dtype::{DType, DecimalDType, FieldNames, Nullability, i256},
	extension::datetime::TimeUnit,
	validity::Validity,
};
use vortex_buffer::{BitBuffer, Buffer};

use crate::native::{
	ColumnWriter, DURATION_FIELDS, WIDE_WIDTH,
	cells::{decimal_dtype, encode_any, mismatch, nullability, ordered, put, unscaled},
	dictionary_entry::{DICTIONARY_ENTRY_WIDTH, encode},
	nullable,
};

pub(crate) enum Cells {
	Bool(Vec<bool>),
	Int8(Vec<i8>),
	Int16(Vec<i16>),
	Int32(Vec<i32>),
	Int64(Vec<i64>),
	Uint8(Vec<u8>),
	Uint16(Vec<u16>),
	Uint32(Vec<u32>),
	Uint64(Vec<u64>),
	Float32(Vec<f32>),
	Float64(Vec<f64>),
	Date(Vec<i32>),
	DateTime(Vec<i64>),
	Time(Vec<i64>),
	Duration {
		months: Vec<i32>,
		days: Vec<i32>,
		nanos: Vec<i64>,
	},
	Fixed {
		width: usize,
		bytes: Vec<u8>,
	},
	Decimal128 {
		decimal: DecimalDType,
		scale: u8,
		values: Vec<i128>,
	},
	Decimal256 {
		decimal: DecimalDType,
		scale: u8,
		values: Vec<i256>,
	},
	Binary(Vec<Option<Vec<u8>>>),
}

impl ColumnWriter {
	pub fn new(field_type: &FieldType) -> Self {
		let bare = field_type.value_type.clone();
		let cells = match &bare {
			ValueType::Bool => Cells::Bool(Vec::new()),
			ValueType::Int8 => Cells::Int8(Vec::new()),
			ValueType::Int16 => Cells::Int16(Vec::new()),
			ValueType::Int32 => Cells::Int32(Vec::new()),
			ValueType::Int64 => Cells::Int64(Vec::new()),
			ValueType::Uint8 => Cells::Uint8(Vec::new()),
			ValueType::Uint16 => Cells::Uint16(Vec::new()),
			ValueType::Uint32 => Cells::Uint32(Vec::new()),
			ValueType::Uint64 => Cells::Uint64(Vec::new()),
			ValueType::Float32 => Cells::Float32(Vec::new()),
			ValueType::Float64 => Cells::Float64(Vec::new()),
			ValueType::Date => Cells::Date(Vec::new()),
			ValueType::DateTime => Cells::DateTime(Vec::new()),
			ValueType::Time => Cells::Time(Vec::new()),
			ValueType::Duration => Cells::Duration {
				months: Vec::new(),
				days: Vec::new(),
				nanos: Vec::new(),
			},
			ValueType::Int128
			| ValueType::Uint128
			| ValueType::Uuid4
			| ValueType::Uuid7
			| ValueType::IdentityId => Cells::Fixed {
				width: WIDE_WIDTH,
				bytes: Vec::new(),
			},
			ValueType::DictionaryId(_) => Cells::Fixed {
				width: DICTIONARY_ENTRY_WIDTH,
				bytes: Vec::new(),
			},
			ValueType::Decimal {
				precision,
				scale,
			} => {
				let decimal = decimal_dtype(*precision, *scale);
				match precision.value() <= DECIMAL128_MAX_PRECISION {
					true => Cells::Decimal128 {
						decimal,
						scale: scale.value(),
						values: Vec::new(),
					},
					false => Cells::Decimal256 {
						decimal,
						scale: scale.value(),
						values: Vec::new(),
					},
				}
			}
			ValueType::Utf8
			| ValueType::Enum(_)
			| ValueType::Blob
			| ValueType::Any
			| ValueType::List(_)
			| ValueType::Record(_)
			| ValueType::Tuple(_)
			| ValueType::Digest {
				..
			} => Cells::Binary(Vec::new()),
		};
		Self {
			bare,
			declared: field_type.clone(),
			nullable: nullable(field_type),
			valid: Vec::new(),
			cells,
		}
	}

	pub fn append(&mut self, row: &Row, slot: RowSlot) -> Result<(), ValueError> {
		let defined = match &mut self.cells {
			Cells::Bool(values) => put(values, row.bool(slot)),
			Cells::Int8(values) => put(values, row.i8(slot)),
			Cells::Int16(values) => put(values, row.i16(slot)),
			Cells::Int32(values) => put(values, row.i32(slot)),
			Cells::Int64(values) => put(values, row.i64(slot)),
			Cells::Uint8(values) => put(values, row.u8(slot)),
			Cells::Uint16(values) => put(values, row.u16(slot)),
			Cells::Uint32(values) => put(values, row.u32(slot)),
			Cells::Uint64(values) => put(values, row.u64(slot)),
			Cells::Float32(values) => put(values, row.f32(slot)),
			Cells::Float64(values) => put(values, row.f64(slot)),
			Cells::Date(values) => put(values, row.date(slot).map(|date| date.to_days_since_epoch())),
			Cells::DateTime(values) => put(values, row.datetime(slot).map(|instant| instant.to_nanos())),
			Cells::Time(values) => {
				put(values, row.time(slot).map(|time| time.to_nanos_since_midnight() as i64))
			}
			Cells::Duration {
				months,
				days,
				nanos,
			} => {
				let duration = row.duration(slot);
				put(months, duration.map(|duration| duration.get_months()));
				put(days, duration.map(|duration| duration.get_days()));
				put(nanos, duration.map(|duration| duration.get_nanos()))
			}
			Cells::Fixed {
				width,
				bytes,
			} => {
				let cell = match &self.bare {
					ValueType::Int128 => row.i128(slot).map(|value| ordered(value).to_vec()),
					ValueType::Uint128 => row.u128(slot).map(|value| ordered(value).to_vec()),
					ValueType::Uuid4 => row.uuid4(slot).map(|value| value.as_bytes().to_vec()),
					ValueType::Uuid7 => row.uuid7(slot).map(|value| value.as_bytes().to_vec()),
					ValueType::IdentityId => {
						row.identity_id(slot).map(|value| value.as_bytes().to_vec())
					}
					_ => row.dictionary_id(slot).map(|entry| {
						let mut stored = encode(entry);
						stored.reverse();
						stored.to_vec()
					}),
				};
				match cell {
					Some(cell) => {
						bytes.extend_from_slice(&cell);
						true
					}
					None => {
						bytes.resize(bytes.len() + *width, 0);
						false
					}
				}
			}
			Cells::Decimal128 {
				scale,
				values,
				..
			} => match row.decimal(slot) {
				Some(decimal) => {
					let unscaled = unscaled(&decimal, *scale)?;
					values.push(unscaled.maybe_i128().ok_or_else(|| {
						internal_error!("decimal {} does not fit a 128 bit column", decimal)
					})?);
					true
				}
				None => {
					values.push(0);
					false
				}
			},
			Cells::Decimal256 {
				scale,
				values,
				..
			} => match row.decimal(slot) {
				Some(decimal) => {
					values.push(unscaled(&decimal, *scale)?);
					true
				}
				None => {
					values.push(i256::from_i128(0));
					false
				}
			},
			Cells::Binary(values) => {
				let cell = match &self.bare {
					ValueType::Utf8 => row.utf8(slot).map(|text| text.as_bytes().to_vec()),
					ValueType::Blob => row.blob(slot).map(<[u8]>::to_vec),
					ValueType::Enum(_) => match row.value(slot) {
						Value::None {
							..
						} => None,
						Value::Enum(variant, _) => Some(variant.variant.into_bytes()),
						Value::Utf8(text) => Some(text.into_bytes()),
						value => return Err(mismatch(&value, &self.declared)),
					},
					ValueType::Digest {
						..
					} => match row.value(slot) {
						Value::None {
							..
						} => None,
						Value::Digest(digest) => Some(digest.encode()),
						value => return Err(mismatch(&value, &self.declared)),
					},
					_ => match row.value(slot) {
						Value::None {
							..
						} => None,
						Value::Any(inner) => Some(encode_any(&inner)?),
						value => Some(encode_any(&value)?),
					},
				};
				let defined = cell.is_some();
				values.push(cell);
				defined
			}
		};
		if !defined && !self.nullable {
			return Err(internal_error!(
				"a column of type {:?} holds a none but is not optional",
				self.declared
			));
		}
		self.valid.push(defined);
		Ok(())
	}

	pub fn append_value(&mut self, value: Value) -> Result<(), ValueError> {
		let row = Row::new(Default::default(), [value].into_iter().collect());
		self.append(&row, RowSlot::Overlay(RowOverlayIndex::FIRST))
	}

	pub fn finish(self) -> ArrayRef {
		let len = self.valid.len();
		let validity = match self.nullable {
			true => Validity::from_bit_buffer(BitBuffer::from_iter(self.valid), Nullability::Nullable),
			false => Validity::NonNullable,
		};
		match self.cells {
			Cells::Bool(values) => BoolArray::new(BitBuffer::from_iter(values), validity).into_array(),
			Cells::Int8(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Int16(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Int32(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Int64(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint8(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint16(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint32(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint64(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Float32(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Float64(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Date(values) => TemporalArray::new_date(
				PrimitiveArray::new(values, validity).into_array(),
				TimeUnit::Days,
			)
			.into_array(),
			Cells::DateTime(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Time(values) => TemporalArray::new_time(
				PrimitiveArray::new(values, validity).into_array(),
				TimeUnit::Nanoseconds,
			)
			.into_array(),
			Cells::Duration {
				months,
				days,
				nanos,
			} => StructArray::new(
				FieldNames::from(DURATION_FIELDS.to_vec()),
				[
					PrimitiveArray::new(months, Validity::NonNullable).into_array(),
					PrimitiveArray::new(days, Validity::NonNullable).into_array(),
					PrimitiveArray::new(nanos, Validity::NonNullable).into_array(),
				],
				len,
				validity,
			)
			.into_array(),
			Cells::Fixed {
				width,
				bytes,
			} => FixedSizeListArray::new(
				PrimitiveArray::new(bytes, Validity::NonNullable).into_array(),
				width as u32,
				validity,
				len,
			)
			.into_array(),
			Cells::Decimal128 {
				decimal,
				values,
				..
			} => DecimalArray::new(Buffer::from(values), decimal, validity).into_array(),
			Cells::Decimal256 {
				decimal,
				values,
				..
			} => DecimalArray::new(Buffer::from(values), decimal, validity).into_array(),
			Cells::Binary(values) => {
				VarBinViewArray::from_iter(values, DType::Binary(nullability(self.nullable)))
					.into_array()
			}
		}
	}
}
