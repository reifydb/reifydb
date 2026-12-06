// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{
	ArrayRef, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
	LargeStringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, builder::LargeBinaryBuilder,
};
use reifydb_value::value::{
	blob::Blob,
	container::{
		decimal_array::decimal_array,
		digest_array::push_digest,
		temporal_array::{date_array, datetime_array, duration_array, time_array},
		uuid_array::{identity_id_array, uuid4_array, uuid7_array},
		varlen_array::blob_array,
		wide_int_array::wide_array,
	},
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	duration::Duration,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	value_type::ValueType,
};

use crate::{
	error::DecodeError,
	json::from::{
		cell_error, parse_blob, parse_date_text, parse_datetime_text, parse_decimal_text, parse_digest_text,
		parse_duration_text, parse_identity_id, parse_time_text, parse_uuid4_text, parse_uuid7_text,
	},
};

fn cells<T: Clone>(
	name: &str,
	ty: &ValueType,
	rows: Vec<Option<String>>,
	filler: T,
	parse: impl Fn(&str) -> Option<T>,
) -> Result<Vec<T>, DecodeError> {
	rows.into_iter()
		.enumerate()
		.map(|(row, cell)| match cell {
			None => Ok(filler.clone()),
			Some(text) => parse(&text).ok_or_else(|| cell_error(name, row, ty, &text)),
		})
		.collect()
}

pub(crate) fn base_column(
	name: &str,
	base: &ValueType,
	rows: Vec<Option<String>>,
) -> Result<(ValueType, ArrayRef), DecodeError> {
	let array: ArrayRef = match base {
		ValueType::Option(inner) => return base_column(name, inner, rows),
		ValueType::Bool => Arc::new(BooleanArray::from(cells(name, base, rows, false, |s| s.parse().ok())?)),
		ValueType::Float32 => Arc::new(Float32Array::from(cells(name, base, rows, 0.0f32, |s| {
			s.parse().ok().map(OrderedF32::canonical)
		})?)),
		ValueType::Float64 => Arc::new(Float64Array::from(cells(name, base, rows, 0.0f64, |s| {
			s.parse().ok().map(OrderedF64::canonical)
		})?)),
		ValueType::Int8 => Arc::new(Int8Array::from(cells(name, base, rows, 0i8, |s| s.parse().ok())?)),
		ValueType::Int16 => Arc::new(Int16Array::from(cells(name, base, rows, 0i16, |s| s.parse().ok())?)),
		ValueType::Int32 => Arc::new(Int32Array::from(cells(name, base, rows, 0i32, |s| s.parse().ok())?)),
		ValueType::Int64 => Arc::new(Int64Array::from(cells(name, base, rows, 0i64, |s| s.parse().ok())?)),
		ValueType::Int128 => Arc::new(wide_array(cells(name, base, rows, 0i128, |s| s.parse().ok())?)),
		ValueType::Uint8 => Arc::new(UInt8Array::from(cells(name, base, rows, 0u8, |s| s.parse().ok())?)),
		ValueType::Uint16 => Arc::new(UInt16Array::from(cells(name, base, rows, 0u16, |s| s.parse().ok())?)),
		ValueType::Uint32 => Arc::new(UInt32Array::from(cells(name, base, rows, 0u32, |s| s.parse().ok())?)),
		ValueType::Uint64 => Arc::new(UInt64Array::from(cells(name, base, rows, 0u64, |s| s.parse().ok())?)),
		ValueType::Uint128 => Arc::new(wide_array(cells(name, base, rows, 0u128, |s| s.parse().ok())?)),
		ValueType::Date => Arc::new(date_array(cells(
			name,
			base,
			rows,
			Date::from_ymd(1970, 1, 1).unwrap(),
			parse_date_text,
		)?)),
		ValueType::DateTime => Arc::new(datetime_array(cells(
			name,
			base,
			rows,
			DateTime::from_epoch_secs(0).unwrap(),
			parse_datetime_text,
		)?)),
		ValueType::Time => Arc::new(time_array(cells(
			name,
			base,
			rows,
			Time::from_hms(0, 0, 0).unwrap(),
			parse_time_text,
		)?)),
		ValueType::Duration => {
			Arc::new(duration_array(cells(name, base, rows, Duration::zero(), parse_duration_text)?))
		}
		ValueType::Uuid4 => Arc::new(uuid4_array(cells(
			name,
			base,
			rows,
			parse_uuid4_text("00000000-0000-4000-8000-000000000000").unwrap(),
			parse_uuid4_text,
		)?)),
		ValueType::Uuid7 => Arc::new(uuid7_array(cells(
			name,
			base,
			rows,
			parse_uuid7_text("00000000-0000-7000-8000-000000000000").unwrap(),
			parse_uuid7_text,
		)?)),
		ValueType::IdentityId => Arc::new(identity_id_array(cells(
			name,
			base,
			rows,
			parse_identity_id("00000000-0000-7000-8000-000000000000").unwrap(),
			parse_identity_id,
		)?)),
		ValueType::Blob => Arc::new(blob_array(&cells(name, base, rows, Blob::new(vec![]), parse_blob)?)),
		ValueType::Decimal {
			precision,
			scale,
		} => decimal_array(
			*precision,
			*scale,
			cells(name, base, rows, Decimal::zero(), |text| parse_decimal_text(text, *precision, *scale))?,
		)
		.into_array(),
		ValueType::Digest {
			inner,
			accuracy,
		} => {
			let mut builder = LargeBinaryBuilder::with_capacity(rows.len(), 0);
			for (row, cell) in rows.into_iter().enumerate() {
				match cell {
					None => builder.append_null(),
					Some(text) => {
						let digest = parse_digest_text(inner, *accuracy, &text)
							.ok_or_else(|| cell_error(name, row, base, &text))?;
						push_digest(&mut builder, &digest);
					}
				}
			}
			Arc::new(builder.finish())
		}
		ValueType::Utf8
		| ValueType::Any
		| ValueType::DictionaryId
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_) => {
			let strings = cells(name, base, rows, String::new(), |s| Some(s.to_string()))?;
			return Ok((ValueType::Utf8, Arc::new(LargeStringArray::from(strings))));
		}
		ValueType::Enum(_) => {
			let strings = cells(name, base, rows, String::new(), |s| Some(s.to_string()))?;
			Arc::new(LargeStringArray::from(strings))
		}
	};
	Ok((base.clone(), array))
}
