// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod delta;
pub(crate) mod rle;

use ethnum::I256;
use reifydb_value::{
	encoding::LeBytes,
	value::{
		Value,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, scalar::ScalarType},
	},
};

use super::{Cells, cells, column_type_from_code};
use crate::{
	error::DecodeError,
	result_set::{
		encoding::{
			delta::wide::{
				decode_delta_i128, decode_delta_i256, decode_delta_rle_i128, decode_delta_rle_i256,
			},
			rle::decode_rle,
		},
		format::Encoding,
	},
	tag::ValueKind,
	unscaled::{NARROW, WIDE, check_unscaled, decode_params, family_type, read_le, width},
};

pub(crate) fn decode_fixed_plain(type_code: u8, row_count: usize, data: &[u8]) -> Option<Result<Cells, DecodeError>> {
	let ty = match column_type_from_code(type_code) {
		Ok(ty) => ty,
		Err(e) => return Some(Err(e)),
	};

	let result = match ty {
		ValueType::Bool => match packed_bits(data, row_count) {
			Ok(()) => Ok((0..row_count)
				.map(|i| Some(Value::Bool(data[i / 8] & (1 << (i % 8)) != 0)))
				.collect()),
			Err(e) => Err(e),
		},
		ValueType::Float32 => decode_le_array::<f32>(data, row_count).map(|mut values| {
			for v in values.iter_mut() {
				*v = OrderedF32::canonical(*v);
			}
			cells(values)
		}),
		ValueType::Float64 => decode_le_array::<f64>(data, row_count).map(|mut values| {
			for v in values.iter_mut() {
				*v = OrderedF64::canonical(*v);
			}
			cells(values)
		}),
		ValueType::Int8 => decode_le_array::<i8>(data, row_count).map(cells),
		ValueType::Int16 => decode_le_array::<i16>(data, row_count).map(cells),
		ValueType::Int32 => decode_le_array::<i32>(data, row_count).map(cells),
		ValueType::Int64 => decode_le_array::<i64>(data, row_count).map(cells),
		ValueType::Int128 => decode_le_array::<i128>(data, row_count).map(cells),
		ValueType::Uint8 => decode_le_array::<u8>(data, row_count).map(cells),
		ValueType::Uint16 => decode_le_array::<u16>(data, row_count).map(cells),
		ValueType::Uint32 => decode_le_array::<u32>(data, row_count).map(cells),
		ValueType::Uint64 => decode_le_array::<u64>(data, row_count).map(cells),
		ValueType::Uint128 => decode_le_array::<u128>(data, row_count).map(cells),
		ValueType::Date => decode_date_plain(data, row_count),
		ValueType::DateTime => decode_datetime_plain(data, row_count),
		ValueType::Time => decode_time_plain(data, row_count),
		ValueType::Duration => decode_duration_plain(data, row_count),
		ValueType::IdentityId => decode_le_array::<IdentityId>(data, row_count).map(cells),
		ValueType::Uuid4 => decode_le_array::<Uuid4>(data, row_count).map(cells),
		ValueType::Uuid7 => decode_le_array::<Uuid7>(data, row_count).map(cells),
		_ => return None,
	};

	Some(result)
}

pub(crate) fn decode_unscaled_column(
	kind: ValueKind,
	encoding: Encoding,
	row_count: usize,
	data: &[u8],
	extra: &[u8],
) -> Result<(ValueType, Cells), DecodeError> {
	let &[precision, scale] = extra else {
		return Err(DecodeError::InvalidData(format!(
			"{kind:?} column needs precision and scale in 2 extra bytes, found {}",
			extra.len()
		)));
	};
	let (precision, scale) = decode_params(precision, scale)?;
	let value_type = family_type(kind, precision, scale)?;
	let narrow = width(precision) == NARROW;
	let values: Vec<I256> = match encoding {
		Encoding::Plain => (0..row_count)
			.map(|i| fixed_slot(data, i, width(precision)).map(read_le))
			.collect::<Result<_, _>>()?,
		Encoding::Rle if narrow => decode_rle(data, row_count, NARROW, |b| read_le(&b[..NARROW]))?,
		Encoding::Rle => decode_rle(data, row_count, WIDE, |b| read_le(&b[..WIDE]))?,
		Encoding::Delta if narrow => decode_delta_i128(data, row_count)?.into_iter().map(I256::new).collect(),
		Encoding::Delta => decode_delta_i256(data, row_count)?,
		Encoding::DeltaRle if narrow => {
			decode_delta_rle_i128(data, row_count)?.into_iter().map(I256::new).collect()
		}
		Encoding::DeltaRle => decode_delta_rle_i256(data, row_count)?,
		Encoding::Dict | Encoding::BitPack => {
			return Err(DecodeError::InvalidData(format!(
				"{encoding:?} encoding not supported for type {kind:?}"
			)));
		}
	};
	for &value in &values {
		check_unscaled(kind, value, precision)?;
	}
	let cells = values
		.into_iter()
		.map(|value| {
			Some(Value::Decimal(
				Decimal::from_parts(value, scale.value(), precision)
					.expect("a decimal array holds only valid decimals"),
			))
		})
		.collect();
	Ok((value_type, cells))
}

fn decode_le_array<T: LeBytes>(data: &[u8], row_count: usize) -> Result<Vec<T>, DecodeError> {
	let mut values = Vec::with_capacity(row_count);
	for i in 0..row_count {
		values.push(T::read_le(fixed_slot(data, i, T::ENCODED_SIZE)?));
	}
	Ok(values)
}

fn packed_bits(data: &[u8], row_count: usize) -> Result<(), DecodeError> {
	let expected = row_count.div_ceil(8);
	if data.len() < expected {
		return Err(DecodeError::UnexpectedEof {
			expected,
			available: data.len(),
		});
	}
	Ok(())
}

fn fixed_slot(data: &[u8], index: usize, width: usize) -> Result<&[u8], DecodeError> {
	let start = index * width;
	let end = start + width;
	data.get(start..end).ok_or(DecodeError::UnexpectedEof {
		expected: end,
		available: data.len(),
	})
}

fn decode_date_plain(data: &[u8], row_count: usize) -> Result<Cells, DecodeError> {
	let mut values = Vec::with_capacity(row_count);
	for i in 0..row_count {
		let days = i32::read_le(fixed_slot(data, i, Date::ENCODED_SIZE)?);
		let date = Date::from_days_since_epoch(days)
			.ok_or_else(|| DecodeError::InvalidData(format!("invalid date days: {}", days)))?;
		values.push(date);
	}
	Ok(cells(values))
}

fn decode_datetime_plain(data: &[u8], row_count: usize) -> Result<Cells, DecodeError> {
	let mut values = Vec::with_capacity(row_count);
	for i in 0..row_count {
		values.push(DateTime::read_le(fixed_slot(data, i, DateTime::ENCODED_SIZE)?));
	}
	Ok(cells(values))
}

fn decode_time_plain(data: &[u8], row_count: usize) -> Result<Cells, DecodeError> {
	let mut values = Vec::with_capacity(row_count);
	for i in 0..row_count {
		let nanos = u64::read_le(fixed_slot(data, i, Time::ENCODED_SIZE)?);
		let time = Time::from_nanos_since_midnight(nanos)
			.ok_or_else(|| DecodeError::InvalidData(format!("invalid time nanos: {}", nanos)))?;
		values.push(time);
	}
	Ok(cells(values))
}

fn decode_duration_plain(data: &[u8], row_count: usize) -> Result<Cells, DecodeError> {
	let mut values = Vec::with_capacity(row_count);
	for i in 0..row_count {
		let slot = fixed_slot(data, i, Duration::ENCODED_SIZE)?;
		let months = i32::read_le(slot);
		let days = i32::read_le(&slot[i32::ENCODED_SIZE..]);
		let nanos = i64::read_le(&slot[2 * i32::ENCODED_SIZE..]);
		let dur = Duration::new(months, days, nanos)
			.map_err(|e| DecodeError::InvalidData(format!("invalid duration: {}", e)))?;
		values.push(dur);
	}
	Ok(cells(values))
}

pub(crate) fn decode_dictionary_column(
	encoding: Encoding,
	row_count: usize,
	data: &[u8],
	decoded: ScalarType,
) -> Result<Cells, DecodeError> {
	match encoding {
		Encoding::Plain | Encoding::BitPack => decode_dictionary_ids(data, row_count, decoded),
		other => Err(DecodeError::InvalidData(format!("{other:?} encoding not supported for dictionary ids"))),
	}
}

fn decode_dictionary_ids(data: &[u8], row_count: usize, decoded: ScalarType) -> Result<Cells, DecodeError> {
	if row_count == 0 {
		return Ok(Vec::new());
	}
	let disc = *data.first().ok_or(DecodeError::UnexpectedEof {
		expected: 1,
		available: 0,
	})?;
	let width = match disc {
		1 | 2 | 4 | 8 | 16 => disc as usize,
		_ => {
			return Err(DecodeError::InvalidData(format!("invalid dictionary discriminator: {}", disc)));
		}
	};
	let rows = &data[1..];
	let mut values = Vec::with_capacity(row_count);
	for i in 0..row_count {
		let slot = fixed_slot(rows, i, width)?;
		values.push(match disc {
			1 => DictionaryEntryId::U8(u8::read_le(slot)),
			2 => DictionaryEntryId::U16(u16::read_le(slot)),
			4 => DictionaryEntryId::U32(u32::read_le(slot)),
			8 => DictionaryEntryId::U64(u64::read_le(slot)),
			_ => DictionaryEntryId::U128(u128::read_le(slot)),
		});
	}
	Ok(values.into_iter().map(|entry| Some(Value::DictionaryId(entry, decoded.clone()))).collect())
}
