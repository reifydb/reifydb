// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::size_of, ptr, str, sync::Arc};

use arrow_array::{
	Array, ArrayRef, Date32Array, FixedSizeBinaryArray, IntervalMonthDayNanoArray, LargeBinaryArray,
	LargeStringArray, Time64NanosecondArray, TimestampNanosecondArray,
};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_codec::{
	extern_c::cells::{decode_any_cell, decode_dictionary_id_cell, decode_duration_cell},
	tag::ValueKind,
};
use reifydb_core::value::column::{
	factory::{
		bool, dictionary_id, float32, float64, int8, int16, int32, int64, int128, none, uint8, uint16, uint32,
		uint64, uint128,
	},
	nulls::with_nulls,
};
use reifydb_value::{
	util::bitmap::resize,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		container::{
			any_array::any_array_optional,
			temporal_array::{date_array, datetime_array, duration_array, time_array},
			uuid_array::{identityid_array, uuid4_array, uuid7_array},
			varlen_array::blob_array,
		},
		date::Date,
		datetime::DateTime,
		dictionary::DictionaryEntryId,
		duration::Duration,
		identity::IdentityId,
		is::IsNumber,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	},
};
use uuid::Uuid;

use crate::{
	common::{
		buffer_check::{cell_range, malformed},
		extern_wasm::marshal::COLUMN_FLAG_OPTIONAL,
		family::{cell_width, decode_family_column},
	},
	error::SdkError,
};

pub(crate) fn unmarshal_column_data(
	name: &str,
	type_code: ValueKind,
	row_count: usize,
	data: &[u8],
	bitvec: &BooleanBuffer,
	offsets_bytes: &[u8],
) -> Result<(FieldRef, ArrayRef), SdkError> {
	if row_count == 0 {
		return Ok(none(name, 0));
	}

	let column = match type_code {
		ValueKind::Bool => {
			if data.len() * 8 < row_count {
				return Err(malformed(format!(
					"guest sent {} boolean bytes for {row_count} rows",
					data.len()
				)));
			}
			let values: Vec<bool> = (0..row_count).map(|i| (data[i / 8] & (1 << (i % 8))) != 0).collect();
			bool(name, values)
		}
		ValueKind::Float32 => float32(name, unmarshal_numeric::<f32>(data, row_count)?),
		ValueKind::Float64 => float64(name, unmarshal_numeric::<f64>(data, row_count)?),
		ValueKind::Int8 => int8(name, unmarshal_numeric::<i8>(data, row_count)?),
		ValueKind::Int16 => int16(name, unmarshal_numeric::<i16>(data, row_count)?),
		ValueKind::Int32 => int32(name, unmarshal_numeric::<i32>(data, row_count)?),
		ValueKind::Int64 => int64(name, unmarshal_numeric::<i64>(data, row_count)?),
		ValueKind::Int128 => int128(name, unmarshal_numeric::<i128>(data, row_count)?),
		ValueKind::Uint8 => uint8(name, unmarshal_numeric::<u8>(data, row_count)?),
		ValueKind::Uint16 => uint16(name, unmarshal_numeric::<u16>(data, row_count)?),
		ValueKind::Uint32 => uint32(name, unmarshal_numeric::<u32>(data, row_count)?),
		ValueKind::Uint64 => uint64(name, unmarshal_numeric::<u64>(data, row_count)?),
		ValueKind::Uint128 => uint128(name, unmarshal_numeric::<u128>(data, row_count)?),
		ValueKind::Utf8 => typed(name, ValueType::Utf8, unmarshal_utf8(data, row_count, offsets_bytes)?),
		ValueKind::Date => typed(name, ValueType::Date, unmarshal_date(data, row_count)?),
		ValueKind::DateTime => typed(name, ValueType::DateTime, unmarshal_datetime(data, row_count)?),
		ValueKind::Time => typed(name, ValueType::Time, unmarshal_time(data, row_count)?),
		ValueKind::Duration => {
			typed(name, ValueType::Duration, unmarshal_duration(data, row_count, offsets_bytes)?)
		}
		ValueKind::IdentityId => {
			typed(name, ValueType::IdentityId, unmarshal_identity_id(data, row_count, bitvec)?)
		}
		ValueKind::Uuid4 => typed(name, ValueType::Uuid4, unmarshal_uuid4(data, row_count, bitvec)?),
		ValueKind::Uuid7 => typed(name, ValueType::Uuid7, unmarshal_uuid7(data, row_count, bitvec)?),
		ValueKind::Blob => typed(name, ValueType::Blob, unmarshal_blob(data, row_count, offsets_bytes)?),
		ValueKind::Any => typed(name, ValueType::Any, unmarshal_any(data, row_count, offsets_bytes, bitvec)?),
		ValueKind::DictionaryId => {
			dictionary_id(name, unmarshal_dictionary_ids(data, row_count, offsets_bytes)?)
		}
		ValueKind::Decimal => {
			return Err(malformed(format!("guest {type_code:?} column reached the var-len decoder")));
		}
		ValueKind::None => none(name, row_count),
		ValueKind::Type
		| ValueKind::List
		| ValueKind::Record
		| ValueKind::Tuple
		| ValueKind::Digest
		| ValueKind::Enum => {
			return Err(malformed(format!(
				"guest {type_code:?} column is not supported by the wasm marshal"
			)));
		}
	};

	Ok(column)
}

pub(crate) fn unmarshal_family(
	name: &str,
	type_code: ValueKind,
	precision: Precision,
	scale: Scale,
	row_count: usize,
	data: &[u8],
) -> Result<(FieldRef, ArrayRef), SdkError> {
	if row_count == 0 {
		return Ok(none(name, 0));
	}
	let zeros;
	let data = if data.is_empty() {
		zeros = vec![0u8; row_count * cell_width(precision)];
		&zeros[..]
	} else {
		data
	};
	decode_family_column(name, type_code, precision, scale, data, row_count)
		.map_err(|e| malformed(format!("guest {type_code:?} column: {e}")))
}

fn typed(name: &str, value_type: ValueType, array: impl Array + 'static) -> (FieldRef, ArrayRef) {
	named(name, FieldType::from(value_type), Arc::new(array))
}

fn read_offsets(bytes: &[u8]) -> Vec<u64> {
	bytes.chunks_exact(size_of::<u64>()).map(|chunk| u64::from_le_bytes(chunk.try_into().unwrap())).collect()
}

fn cell_ranges(
	data: &[u8],
	row_count: usize,
	offsets_bytes: &[u8],
	what: &str,
) -> Result<Vec<(usize, usize)>, SdkError> {
	let offsets = read_offsets(offsets_bytes);
	if offsets.len() < row_count + 1 {
		return Err(malformed(format!(
			"guest sent {} offsets for {row_count} rows of {what}, needing {}",
			offsets.len(),
			row_count + 1
		)));
	}
	let what = format!("guest {what}");
	(0..row_count).map(|i| cell_range(&offsets, data.len(), i, &what)).collect()
}

pub(crate) fn maybe_wrap_option(
	inner: (FieldRef, ArrayRef),
	bitvec: BooleanBuffer,
	flags: u8,
	index: usize,
) -> Result<(FieldRef, ArrayRef), SdkError> {
	if inner.1.data_type().is_null() {
		return Ok(inner);
	}
	let has_nones = bitvec.iter().any(|b| !b);
	if flags & COLUMN_FLAG_OPTIONAL == 0 {
		if has_nones {
			return Err(malformed(format!("guest column {index} marks a none row but is not optional")));
		}
		return Ok(inner);
	}
	let len = inner.1.len();
	Ok(with_nulls(inner, NullBuffer::new(resize(&bitvec, len)))?)
}

fn unmarshal_numeric<T: Copy + Default + IsNumber>(data: &[u8], row_count: usize) -> Result<Vec<T>, SdkError> {
	if data.is_empty() {
		return Ok(vec![T::default(); row_count]);
	}
	let needed = row_count * size_of::<T>();
	if data.len() < needed {
		return Err(malformed(format!(
			"guest sent {} data bytes for {row_count} rows of {} bytes each",
			data.len(),
			size_of::<T>()
		)));
	}
	let mut values = vec![T::default(); row_count];
	// SAFETY: `needed` bytes were just bounds-checked against `data`, and the freshly allocated `values`
	// holds exactly that many writable bytes at alignment 1; the two allocations are disjoint, and every
	// `T` reaching here is a primitive with no invalid bit patterns.
	unsafe {
		ptr::copy_nonoverlapping(data.as_ptr(), values.as_mut_ptr() as *mut u8, needed);
	}
	Ok(values)
}

fn unmarshal_raw<T: Copy + Default>(data: &[u8], row_count: usize, what: &str) -> Result<Vec<T>, SdkError> {
	let needed = row_count * size_of::<T>();
	if data.len() < needed {
		return Err(malformed(format!(
			"guest sent {} {what} bytes for {row_count} rows of {} bytes each",
			data.len(),
			size_of::<T>()
		)));
	}
	let mut values = vec![T::default(); row_count];
	// SAFETY: `needed` bytes were just bounds-checked against `data`, and the freshly allocated `values`
	// holds exactly that many writable bytes at alignment 1; the two allocations are disjoint, and every
	// `T` reaching here is a primitive with no invalid bit patterns.
	unsafe {
		ptr::copy_nonoverlapping(data.as_ptr(), values.as_mut_ptr() as *mut u8, needed);
	}
	Ok(values)
}

fn unmarshal_utf8(data: &[u8], row_count: usize, offsets_bytes: &[u8]) -> Result<LargeStringArray, SdkError> {
	if data.is_empty() || offsets_bytes.is_empty() {
		return Ok(LargeStringArray::from(vec![String::new(); row_count]));
	}
	let strings = cell_ranges(data, row_count, offsets_bytes, "utf8")?
		.into_iter()
		.map(|(start, end)| {
			str::from_utf8(&data[start..end])
				.map(str::to_string)
				.map_err(|_| malformed("guest utf8 cell is not utf8".to_string()))
		})
		.collect::<Result<Vec<String>, SdkError>>()?;
	Ok(LargeStringArray::from(strings))
}

fn unmarshal_date(data: &[u8], row_count: usize) -> Result<Date32Array, SdkError> {
	if data.is_empty() {
		return Ok(date_array(vec![Date::default(); row_count]));
	}
	let dates = unmarshal_raw::<i32>(data, row_count, "date")?
		.into_iter()
		.map(|days| {
			Date::from_days_since_epoch(days)
				.ok_or_else(|| malformed(format!("guest date is {days} days since the epoch")))
		})
		.collect::<Result<Vec<Date>, SdkError>>()?;
	Ok(date_array(dates))
}

fn unmarshal_datetime(data: &[u8], row_count: usize) -> Result<TimestampNanosecondArray, SdkError> {
	if data.is_empty() {
		return Ok(datetime_array(vec![DateTime::default(); row_count]));
	}
	let datetimes: Vec<DateTime> =
		unmarshal_raw::<i64>(data, row_count, "datetime")?.into_iter().map(DateTime::from_nanos).collect();
	Ok(datetime_array(datetimes))
}

fn unmarshal_time(data: &[u8], row_count: usize) -> Result<Time64NanosecondArray, SdkError> {
	if data.is_empty() {
		return Ok(time_array(vec![Time::default(); row_count]));
	}
	let times = unmarshal_raw::<u64>(data, row_count, "time")?
		.into_iter()
		.map(|nanos| {
			Time::from_nanos_since_midnight(nanos)
				.ok_or_else(|| malformed(format!("guest time is {nanos} nanoseconds since midnight")))
		})
		.collect::<Result<Vec<Time>, SdkError>>()?;
	Ok(time_array(times))
}

fn unmarshal_duration(
	data: &[u8],
	row_count: usize,
	offsets_bytes: &[u8],
) -> Result<IntervalMonthDayNanoArray, SdkError> {
	if data.is_empty() || offsets_bytes.is_empty() {
		return Ok(duration_array(vec![Duration::default(); row_count]));
	}
	let durations = cell_ranges(data, row_count, offsets_bytes, "duration")?
		.into_iter()
		.map(|(start, end)| {
			decode_duration_cell(&data[start..end])
				.map_err(|e| malformed(format!("guest duration cell: {e}")))
		})
		.collect::<Result<Vec<Duration>, SdkError>>()?;
	Ok(duration_array(durations))
}

fn unmarshal_uuids<T>(
	data: &[u8],
	row_count: usize,
	what: &str,
	build: impl Fn(Uuid) -> T,
) -> Result<Vec<T>, SdkError> {
	let needed = row_count * 16;
	if data.len() < needed {
		return Err(malformed(format!("guest sent {} {what} bytes for {row_count} rows", data.len())));
	}
	Ok(data[..needed].chunks_exact(16).map(|chunk| build(Uuid::from_bytes(chunk.try_into().unwrap()))).collect())
}

fn unmarshal_identity_id(
	data: &[u8],
	row_count: usize,
	defined: &BooleanBuffer,
) -> Result<FixedSizeBinaryArray, SdkError> {
	if data.is_empty() {
		return Ok(identityid_array(vec![IdentityId::default(); row_count]));
	}
	let uuids = unmarshal_uuids(data, row_count, "identity id", |uuid| uuid)?;
	Ok(identityid_array(versioned_uuids(uuids, defined, "identity id", 7, |uuid| IdentityId(Uuid7(uuid)))?))
}

fn unmarshal_uuid4(data: &[u8], row_count: usize, defined: &BooleanBuffer) -> Result<FixedSizeBinaryArray, SdkError> {
	if data.is_empty() {
		return Ok(uuid4_array(vec![Uuid4::default(); row_count]));
	}
	let uuids = unmarshal_uuids(data, row_count, "uuid4", |uuid| uuid)?;
	Ok(uuid4_array(versioned_uuids(uuids, defined, "uuid4", 4, Uuid4)?))
}

fn unmarshal_uuid7(data: &[u8], row_count: usize, defined: &BooleanBuffer) -> Result<FixedSizeBinaryArray, SdkError> {
	if data.is_empty() {
		return Ok(uuid7_array(vec![Uuid7::default(); row_count]));
	}
	let uuids = unmarshal_uuids(data, row_count, "uuid7", |uuid| uuid)?;
	Ok(uuid7_array(versioned_uuids(uuids, defined, "uuid7", 7, Uuid7)?))
}

fn versioned_uuids<T>(
	uuids: Vec<Uuid>,
	defined: &BooleanBuffer,
	what: &str,
	expected: usize,
	build: impl Fn(Uuid) -> T,
) -> Result<Vec<T>, SdkError> {
	uuids.into_iter()
		.enumerate()
		.map(|(row, uuid)| match uuid.get_version_num() {
			version if defined.value(row) && version != expected => Err(malformed(format!(
				"guest {what} at row {row} is a uuid v{version}, not a uuid v{expected}"
			))),
			_ => Ok(build(uuid)),
		})
		.collect()
}

fn unmarshal_blob(data: &[u8], row_count: usize, offsets_bytes: &[u8]) -> Result<LargeBinaryArray, SdkError> {
	if data.is_empty() || offsets_bytes.is_empty() {
		return Ok(blob_array(&vec![Blob::empty(); row_count]));
	}
	let blobs: Vec<Blob> = cell_ranges(data, row_count, offsets_bytes, "blob")?
		.into_iter()
		.map(|(start, end)| Blob::new(data[start..end].to_vec()))
		.collect();
	Ok(blob_array(&blobs))
}

fn unmarshal_dictionary_ids(
	data: &[u8],
	row_count: usize,
	offsets_bytes: &[u8],
) -> Result<Vec<DictionaryEntryId>, SdkError> {
	if data.is_empty() || offsets_bytes.is_empty() {
		return Ok(vec![DictionaryEntryId::default(); row_count]);
	}
	cell_ranges(data, row_count, offsets_bytes, "dictionary id")?
		.into_iter()
		.map(|(start, end)| {
			decode_dictionary_id_cell(&data[start..end])
				.map_err(|e| malformed(format!("guest dictionary id cell: {e}")))
		})
		.collect()
}

fn unmarshal_any(
	data: &[u8],
	row_count: usize,
	offsets_bytes: &[u8],
	defined: &BooleanBuffer,
) -> Result<LargeBinaryArray, SdkError> {
	let cells = if data.is_empty() || offsets_bytes.is_empty() {
		vec![Value::none(); row_count]
	} else {
		cell_ranges(data, row_count, offsets_bytes, "any")?
			.into_iter()
			.map(|(start, end)| {
				decode_any_cell(&data[start..end])
					.map_err(|e| malformed(format!("guest any cell: {e}")))
			})
			.collect::<Result<Vec<Value>, SdkError>>()?
	};
	let values = cells
		.into_iter()
		.enumerate()
		.map(|(row, value)| match value {
			Value::None {
				..
			} if defined.value(row) => Err(malformed(format!("guest any cell at row {row} holds a none under a set valid bit"))),
			Value::None {
				..
			} => Ok(None),
			value => Ok(Some(value)),
		})
		.collect::<Result<Vec<Option<Value>>, SdkError>>()?;
	Ok(any_array_optional(values))
}
