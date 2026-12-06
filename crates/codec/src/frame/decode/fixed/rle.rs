// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{
	ArrayRef, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, UInt8Array, UInt16Array,
	UInt32Array, UInt64Array,
};
use reifydb_value::value::{
	container::{
		temporal_array::{date_array, datetime_array, time_array},
		wide_int_array::wide_array,
	},
	date::Date,
	datetime::DateTime,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	value_type::ValueType,
};

use crate::{
	error::DecodeError,
	frame::{
		decode::{column_type_from_code, fixed::array_ref},
		encoding::rle::{decode_rle, decode_rle_i32, decode_rle_i64, decode_rle_u64},
	},
};

pub(crate) fn decode_rle_column(type_code: u8, row_count: usize, data: &[u8]) -> Result<ArrayRef, DecodeError> {
	let ty = column_type_from_code(type_code)?;
	match ty {
		ValueType::Int8 => {
			let values = decode_rle(data, row_count, 1, |b| b[0] as i8)?;
			Ok(array_ref(Int8Array::from(values)))
		}
		ValueType::Int16 => {
			let values = decode_rle(data, row_count, 2, |b| i16::from_le_bytes([b[0], b[1]]))?;
			Ok(array_ref(Int16Array::from(values)))
		}
		ValueType::Int32 => {
			let values = decode_rle_i32(data, row_count)?;
			Ok(array_ref(Int32Array::from(values)))
		}
		ValueType::Int64 => {
			let values = decode_rle_i64(data, row_count)?;
			Ok(array_ref(Int64Array::from(values)))
		}
		ValueType::Uint8 => {
			let values = decode_rle(data, row_count, 1, |b| b[0])?;
			Ok(array_ref(UInt8Array::from(values)))
		}
		ValueType::Uint16 => {
			let values = decode_rle(data, row_count, 2, |b| u16::from_le_bytes([b[0], b[1]]))?;
			Ok(array_ref(UInt16Array::from(values)))
		}
		ValueType::Uint32 => {
			let values = decode_rle(data, row_count, 4, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
			Ok(array_ref(UInt32Array::from(values)))
		}
		ValueType::Uint64 => {
			let values = decode_rle_u64(data, row_count)?;
			Ok(array_ref(UInt64Array::from(values)))
		}
		ValueType::Int128 => {
			let values = decode_rle(data, row_count, 16, |b| {
				i128::from_le_bytes([
					b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11],
					b[12], b[13], b[14], b[15],
				])
			})?;
			Ok(array_ref(wide_array(values)))
		}
		ValueType::Uint128 => {
			let values = decode_rle(data, row_count, 16, |b| {
				u128::from_le_bytes([
					b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11],
					b[12], b[13], b[14], b[15],
				])
			})?;
			Ok(array_ref(wide_array(values)))
		}
		ValueType::Float32 => {
			let mut values =
				decode_rle(data, row_count, 4, |b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
			for v in values.iter_mut() {
				*v = OrderedF32::canonical(*v);
			}
			Ok(array_ref(Float32Array::from(values)))
		}
		ValueType::Float64 => {
			let mut values = decode_rle(data, row_count, 8, |b| {
				f64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
			})?;
			for v in values.iter_mut() {
				*v = OrderedF64::canonical(*v);
			}
			Ok(array_ref(Float64Array::from(values)))
		}
		ValueType::Date => {
			let raw = decode_rle_i32(data, row_count)?;
			let values: Result<Vec<_>, _> = raw
				.into_iter()
				.map(|d| {
					Date::from_days_since_epoch(d).ok_or_else(|| {
						DecodeError::InvalidData(format!("invalid date days: {}", d))
					})
				})
				.collect();
			Ok(array_ref(date_array(values?)))
		}
		ValueType::DateTime => {
			let raw = decode_rle_u64(data, row_count)?;
			let values: Vec<_> = raw.into_iter().map(|n| DateTime::from_nanos(n as i64)).collect();
			Ok(array_ref(datetime_array(values)))
		}
		ValueType::Time => {
			let raw = decode_rle_u64(data, row_count)?;
			let values: Result<Vec<_>, _> = raw
				.into_iter()
				.map(|n| {
					Time::from_nanos_since_midnight(n).ok_or_else(|| {
						DecodeError::InvalidData(format!("invalid time nanos: {}", n))
					})
				})
				.collect();
			Ok(array_ref(time_array(values?)))
		}
		_ => Err(DecodeError::InvalidData(format!("RLE not supported for type {:?}", ty))),
	}
}
