// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	date::Date, datetime::DateTime, ordered_f32::OrderedF32, ordered_f64::OrderedF64, time::Time,
	value_type::ValueType,
};

use crate::{
	error::DecodeError,
	result_set::{
		decode::{Cells, cells, column_type_from_code},
		encoding::rle::{decode_rle, decode_rle_i32, decode_rle_i64, decode_rle_u64},
	},
};

pub(crate) fn decode_rle_column(type_code: u8, row_count: usize, data: &[u8]) -> Result<Cells, DecodeError> {
	let ty = column_type_from_code(type_code)?;
	match ty {
		ValueType::Int8 => {
			let values = decode_rle(data, row_count, 1, |b| b[0] as i8)?;
			Ok(cells(values))
		}
		ValueType::Int16 => {
			let values = decode_rle(data, row_count, 2, |b| i16::from_le_bytes([b[0], b[1]]))?;
			Ok(cells(values))
		}
		ValueType::Int32 => {
			let values = decode_rle_i32(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int64 => {
			let values = decode_rle_i64(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint8 => {
			let values = decode_rle(data, row_count, 1, |b| b[0])?;
			Ok(cells(values))
		}
		ValueType::Uint16 => {
			let values = decode_rle(data, row_count, 2, |b| u16::from_le_bytes([b[0], b[1]]))?;
			Ok(cells(values))
		}
		ValueType::Uint32 => {
			let values = decode_rle(data, row_count, 4, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
			Ok(cells(values))
		}
		ValueType::Uint64 => {
			let values = decode_rle_u64(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int128 => {
			let values = decode_rle(data, row_count, 16, |b| {
				i128::from_le_bytes([
					b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11],
					b[12], b[13], b[14], b[15],
				])
			})?;
			Ok(cells(values))
		}
		ValueType::Uint128 => {
			let values = decode_rle(data, row_count, 16, |b| {
				u128::from_le_bytes([
					b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11],
					b[12], b[13], b[14], b[15],
				])
			})?;
			Ok(cells(values))
		}
		ValueType::Float32 => {
			let mut values =
				decode_rle(data, row_count, 4, |b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
			for v in values.iter_mut() {
				*v = OrderedF32::canonical(*v);
			}
			Ok(cells(values))
		}
		ValueType::Float64 => {
			let mut values = decode_rle(data, row_count, 8, |b| {
				f64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
			})?;
			for v in values.iter_mut() {
				*v = OrderedF64::canonical(*v);
			}
			Ok(cells(values))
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
			Ok(cells(values?))
		}
		ValueType::DateTime => {
			let raw = decode_rle_u64(data, row_count)?;
			let values: Vec<_> = raw.into_iter().map(|n| DateTime::from_nanos(n as i64)).collect();
			Ok(cells(values))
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
			Ok(cells(values?))
		}
		_ => Err(DecodeError::InvalidData(format!("RLE not supported for type {:?}", ty))),
	}
}
