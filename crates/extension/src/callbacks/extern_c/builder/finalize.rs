// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ptr, sync::Arc};

use arrow_array::{Array, ArrayRef, BooleanArray, LargeBinaryArray, LargeStringArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::FieldRef;
use reifydb_codec::{
	extern_c::cells::{decode_any_cell, decode_dictionary_id_cell},
	tag::ValueKind,
};
use reifydb_core::value::column::{
	factory::{
		date, datetime, dictionary_id, duration, float32, float64, identity_id, int8, int16, int32, int64,
		int128, time, uint8, uint16, uint32, uint64, uint128, uuid4, uuid7,
	},
	nulls::with_nulls,
};
use reifydb_sdk::common::{
	extern_c::wire::status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_INVALID_UTF8, EXTERN_C_ERROR_MARSHAL},
	family::decode_family_column,
};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	container::any_array::any_array_optional,
	date::Date,
	datetime::DateTime,
	dictionary::DictionaryEntryId,
	duration::Duration,
	identity::IdentityId,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{
		ValueType,
		field::{FieldType, named},
	},
};

use crate::callbacks::extern_c::builder::assemble::BuilderFailure;

pub(crate) fn finalize_buffer(
	type_code: ValueKind,
	family: Option<(Precision, Scale)>,
	mut data: Vec<u8>,
	offsets: Option<Vec<u64>>,
	bitvec: Option<Vec<u8>>,
	written_count: usize,
) -> Result<(FieldRef, ArrayRef), BuilderFailure> {
	let inner = match type_code {
		ValueKind::Bool => {
			data.truncate(written_count.div_ceil(8));
			typed(
				ValueType::Bool,
				BooleanArray::from(BooleanBuffer::new(Buffer::from_vec(data), 0, written_count)),
			)
		}
		ValueKind::Float32 => float32(
			"",
			numeric_bytes_to_vec::<f32>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Float64 => float64(
			"",
			numeric_bytes_to_vec::<f64>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Int8 => int8(
			"",
			numeric_bytes_to_vec::<i8>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Int16 => int16(
			"",
			numeric_bytes_to_vec::<i16>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Int32 => int32(
			"",
			numeric_bytes_to_vec::<i32>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Int64 => int64(
			"",
			numeric_bytes_to_vec::<i64>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Int128 => int128(
			"",
			numeric_bytes_to_vec::<i128>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Uint8 => uint8(
			"",
			numeric_bytes_to_vec::<u8>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Uint16 => uint16(
			"",
			numeric_bytes_to_vec::<u16>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Uint32 => uint32(
			"",
			numeric_bytes_to_vec::<u32>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Uint64 => uint64(
			"",
			numeric_bytes_to_vec::<u64>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Uint128 => uint128(
			"",
			numeric_bytes_to_vec::<u128>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?,
		),
		ValueKind::Date => {
			let v = numeric_bytes_to_vec::<Date>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			date("", v)
		}
		ValueKind::DateTime => {
			let v = numeric_bytes_to_vec::<DateTime>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			datetime("", v)
		}
		ValueKind::Time => {
			let v = numeric_bytes_to_vec::<Time>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			time("", v)
		}
		ValueKind::Duration => {
			let v = numeric_bytes_to_vec::<Duration>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			duration("", v)
		}
		ValueKind::IdentityId => {
			let v = numeric_bytes_to_vec::<IdentityId>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			identity_id("", v)
		}
		ValueKind::Uuid4 => {
			let v = numeric_bytes_to_vec::<Uuid4>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			uuid4("", v)
		}
		ValueKind::Uuid7 => {
			let v = numeric_bytes_to_vec::<Uuid7>(&data, written_count)
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			uuid7("", v)
		}
		ValueKind::Utf8 => {
			let offsets = offsets.unwrap_or_else(|| vec![0u64]);

			let payload_len = *offsets.last().unwrap_or(&0) as usize;
			data.truncate(payload_len);
			let (offsets, values) = checked_varlen_parts(data, offsets).map_err(BuilderFailure::Code)?;
			typed(
				ValueType::Utf8,
				LargeStringArray::try_new(offsets, values, None)
					.map_err(|_| BuilderFailure::Code(EXTERN_C_ERROR_INVALID_UTF8))?,
			)
		}
		ValueKind::Blob => {
			let offsets = offsets.unwrap_or_else(|| vec![0u64]);
			let payload_len = *offsets.last().unwrap_or(&0) as usize;
			data.truncate(payload_len);
			let (offsets, values) = checked_varlen_parts(data, offsets).map_err(BuilderFailure::Code)?;
			typed(
				ValueType::Blob,
				LargeBinaryArray::try_new(offsets, values, None)
					.map_err(|_| BuilderFailure::Code(EXTERN_C_ERROR_MARSHAL))?,
			)
		}
		ValueKind::Decimal => {
			let (precision, scale) = family.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			decode_family_column("", type_code, precision, scale, &data, written_count)
				.map_err(|_| BuilderFailure::Code(EXTERN_C_ERROR_MARSHAL))?
		}
		ValueKind::Any => {
			let values: Vec<Value> = decode_per_element::<Value>(&data, &offsets, written_count, |bytes| {
				decode_any_cell(bytes).ok()
			})
			.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			let values = values
				.into_iter()
				.enumerate()
				.map(|(row, value)| match value {
					Value::None {
						..
					} if defined_at(&bitvec, row) => Err(EXTERN_C_ERROR_MARSHAL),
					Value::None {
						..
					} => Ok(None),
					value => Ok(Some(value)),
				})
				.collect::<Result<Vec<Option<Value>>, i32>>()
				.map_err(BuilderFailure::Code)?;
			typed(ValueType::Any, any_array_optional(values))
		}
		ValueKind::DictionaryId => {
			let entries: Vec<DictionaryEntryId> =
				decode_per_element::<DictionaryEntryId>(&data, &offsets, written_count, |bytes| {
					decode_dictionary_id_cell(bytes).ok()
				})
				.ok_or(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL))?;
			dictionary_id("", entries)
		}
		_ => return Err(BuilderFailure::Code(EXTERN_C_ERROR_INTERNAL)),
	};
	match bitvec {
		Some(mut bytes) => {
			bytes.truncate(written_count.div_ceil(8));
			let nulls = NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(bytes), 0, written_count));
			with_nulls(inner, nulls).map_err(BuilderFailure::Engine)
		}
		None => Ok(inner),
	}
}

fn typed(value_type: ValueType, array: impl Array + 'static) -> (FieldRef, ArrayRef) {
	let value_type = match array.null_count() > 0 {
		true => ValueType::Option(Box::new(value_type)),
		false => value_type,
	};
	named("", FieldType::from(value_type), Arc::new(array))
}

fn checked_varlen_parts(data: Vec<u8>, offsets: Vec<u64>) -> Result<(OffsetBuffer<i64>, Buffer), i32> {
	let offsets = offsets
		.into_iter()
		.map(i64::try_from)
		.collect::<Result<Vec<i64>, _>>()
		.map_err(|_| EXTERN_C_ERROR_MARSHAL)?;
	let within_data =
		offsets.last().is_some_and(|&last| usize::try_from(last).is_ok_and(|last| last <= data.len()));
	if !within_data || !offsets.is_sorted() {
		return Err(EXTERN_C_ERROR_MARSHAL);
	}
	Ok((OffsetBuffer::new(ScalarBuffer::from(offsets)), Buffer::from_vec(data)))
}

fn decode_per_element<T>(
	data: &[u8],
	offsets: &Option<Vec<u64>>,
	count: usize,
	decode: impl Fn(&[u8]) -> Option<T>,
) -> Option<Vec<T>> {
	let offsets = offsets.as_ref()?;
	if offsets.len() < count + 1 {
		return None;
	}
	let mut out: Vec<T> = Vec::with_capacity(count);
	for i in 0..count {
		let start = offsets[i] as usize;
		let end = offsets[i + 1] as usize;
		if end > data.len() || start > end {
			return None;
		}
		out.push(decode(&data[start..end])?);
	}
	Some(out)
}

pub(crate) fn numeric_bytes_to_vec<T: Copy>(data: &[u8], count: usize) -> Option<Vec<T>> {
	let needed = count.checked_mul(mem::size_of::<T>())?;
	if data.len() < needed {
		return None;
	}
	let mut v: Vec<T> = Vec::with_capacity(count);
	// SAFETY: bounds checked above and `v` is fresh, so no overlap; bytes are copied, so `data` needs no alignment.
	unsafe {
		ptr::copy_nonoverlapping(data.as_ptr(), v.as_mut_ptr() as *mut u8, needed);
		v.set_len(count);
	}
	Some(v)
}

fn defined_at(bitvec: &Option<Vec<u8>>, row: usize) -> bool {
	bitvec.as_ref().is_some_and(|bytes| bytes.get(row / 8).is_some_and(|byte| byte & (1 << (row % 8)) != 0))
}
