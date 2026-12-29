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
		encoding::delta::{
			decode_delta_i32, decode_delta_i64, decode_delta_rle_i32, decode_delta_rle_i64,
			decode_delta_rle_u64, decode_delta_u64,
			narrow::{
				decode_delta_f32, decode_delta_f64, decode_delta_i8, decode_delta_i16,
				decode_delta_rle_f32, decode_delta_rle_f64, decode_delta_rle_i8, decode_delta_rle_i16,
				decode_delta_rle_u8, decode_delta_rle_u16, decode_delta_rle_u32, decode_delta_u8,
				decode_delta_u16, decode_delta_u32,
			},
			wide::{decode_delta_i128, decode_delta_rle_i128, decode_delta_rle_u128, decode_delta_u128},
		},
	},
};

pub(crate) fn decode_delta_column(type_code: u8, row_count: usize, data: &[u8]) -> Result<Cells, DecodeError> {
	let ty = column_type_from_code(type_code)?;
	match ty {
		ValueType::Int8 => {
			let values = decode_delta_i8(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int16 => {
			let values = decode_delta_i16(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int32 => {
			let values = decode_delta_i32(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int64 => {
			let values = decode_delta_i64(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint8 => {
			let values = decode_delta_u8(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint16 => {
			let values = decode_delta_u16(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint32 => {
			let values = decode_delta_u32(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint64 => {
			let values = decode_delta_u64(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int128 => {
			let values = decode_delta_i128(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint128 => {
			let values = decode_delta_u128(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Float32 => {
			let mut values = decode_delta_f32(data, row_count)?;
			for v in values.iter_mut() {
				*v = OrderedF32::canonical(*v);
			}
			Ok(cells(values))
		}
		ValueType::Float64 => {
			let mut values = decode_delta_f64(data, row_count)?;
			for v in values.iter_mut() {
				*v = OrderedF64::canonical(*v);
			}
			Ok(cells(values))
		}
		ValueType::Date => {
			let raw = decode_delta_i32(data, row_count)?;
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
			let raw = decode_delta_i64(data, row_count)?;
			let values: Vec<_> = raw.into_iter().map(DateTime::from_nanos).collect();
			Ok(cells(values))
		}
		ValueType::Time => {
			let raw = decode_delta_u64(data, row_count)?;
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
		_ => Err(DecodeError::InvalidData(format!("Delta not supported for type {:?}", ty))),
	}
}

pub(crate) fn decode_delta_rle_column(type_code: u8, row_count: usize, data: &[u8]) -> Result<Cells, DecodeError> {
	let ty = column_type_from_code(type_code)?;
	match ty {
		ValueType::Int8 => {
			let values = decode_delta_rle_i8(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int16 => {
			let values = decode_delta_rle_i16(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int32 => {
			let values = decode_delta_rle_i32(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int64 => {
			let values = decode_delta_rle_i64(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint8 => {
			let values = decode_delta_rle_u8(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint16 => {
			let values = decode_delta_rle_u16(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint32 => {
			let values = decode_delta_rle_u32(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint64 => {
			let values = decode_delta_rle_u64(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Int128 => {
			let values = decode_delta_rle_i128(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Uint128 => {
			let values = decode_delta_rle_u128(data, row_count)?;
			Ok(cells(values))
		}
		ValueType::Float32 => {
			let mut values = decode_delta_rle_f32(data, row_count)?;
			for v in values.iter_mut() {
				*v = OrderedF32::canonical(*v);
			}
			Ok(cells(values))
		}
		ValueType::Float64 => {
			let mut values = decode_delta_rle_f64(data, row_count)?;
			for v in values.iter_mut() {
				*v = OrderedF64::canonical(*v);
			}
			Ok(cells(values))
		}
		ValueType::Date => {
			let raw = decode_delta_rle_i32(data, row_count)?;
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
			let raw = decode_delta_rle_i64(data, row_count)?;
			let values: Vec<_> = raw.into_iter().map(DateTime::from_nanos).collect();
			Ok(cells(values))
		}
		ValueType::Time => {
			let raw = decode_delta_rle_u64(data, row_count)?;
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
		_ => Err(DecodeError::InvalidData(format!("DeltaRLE not supported for type {:?}", ty))),
	}
}
