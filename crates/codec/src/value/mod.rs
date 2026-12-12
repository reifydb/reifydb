// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, str::from_utf8};

use ethnum::I256;
use reifydb_value::{
	encoding::LeBytes,
	params::Params,
	value::{
		Value,
		blob::Blob,
		constraint::precision::Precision,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		digest::Digest,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, interned::TypeRef},
	},
};

use crate::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	tag::{TypeTag, ValueKind},
	typeinfo::{decode_type_children, decode_value_type, encode_type_children, encode_value_type},
};

pub fn encode_value(value: &Value) -> Result<Vec<u8>, EncodeError> {
	let mut buf = Vec::new();
	encode_value_into(value, &mut buf)?;
	Ok(buf)
}

pub fn encode_value_into(value: &Value, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	buf.push(ValueKind::of_value(value).byte());
	match value {
		Value::None {
			inner,
		} => encode_value_type(inner, buf)?,
		Value::Bool(b) => buf.push(*b as u8),
		Value::Float32(f) => buf.extend_from_slice(&f.to_le_bytes()),
		Value::Float64(f) => buf.extend_from_slice(&f.to_le_bytes()),
		Value::Int8(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Int16(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Int32(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Int64(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Int128(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Utf8(s) => encode_len_prefixed(s.as_bytes(), buf),
		Value::Enum(value, _) => {
			encode_len_prefixed(value.r#enum.as_bytes(), buf);
			encode_len_prefixed(value.variant.as_bytes(), buf);
		}
		Value::Uint8(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Uint16(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Uint32(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Uint64(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Uint128(v) => buf.extend_from_slice(&v.to_le_bytes()),
		Value::Date(d) => buf.extend_from_slice(d.to_le_bytes().as_ref()),
		Value::DateTime(dt) => buf.extend_from_slice(dt.to_le_bytes().as_ref()),
		Value::Time(t) => buf.extend_from_slice(t.to_le_bytes().as_ref()),
		Value::Duration(d) => buf.extend_from_slice(d.to_le_bytes().as_ref()),
		Value::IdentityId(id) => buf.extend_from_slice(id.to_le_bytes().as_ref()),
		Value::Uuid4(u) => buf.extend_from_slice(u.to_le_bytes().as_ref()),
		Value::Uuid7(u) => buf.extend_from_slice(u.to_le_bytes().as_ref()),
		Value::Blob(b) => encode_len_prefixed(b.as_bytes(), buf),
		Value::Decimal(v) => {
			buf.push(v.precision().value());
			buf.push(v.scale());
			buf.extend_from_slice(&v.unscaled().to_le_bytes());
		}
		Value::Any(inner) => encode_value_into(inner, buf)?,
		Value::DictionaryId(id, decoded) => {
			encode_type_children(&ValueType::DictionaryId(*decoded), buf)?;
			match id {
				DictionaryEntryId::U8(v) => {
					buf.push(1);
					buf.extend_from_slice(&v.to_le_bytes());
				}
				DictionaryEntryId::U16(v) => {
					buf.push(2);
					buf.extend_from_slice(&v.to_le_bytes());
				}
				DictionaryEntryId::U32(v) => {
					buf.push(4);
					buf.extend_from_slice(&v.to_le_bytes());
				}
				DictionaryEntryId::U64(v) => {
					buf.push(8);
					buf.extend_from_slice(&v.to_le_bytes());
				}
				DictionaryEntryId::U128(v) => {
					buf.push(16);
					buf.extend_from_slice(&v.to_le_bytes());
				}
			}
		}
		Value::Type(ty) => encode_value_type(ty, buf)?,
		Value::List(items, _) | Value::Tuple(items, _) => {
			encode_type_children(&value.get_type(), buf)?;
			buf.extend_from_slice(&(items.len() as u32).to_le_bytes());
			for item in items {
				encode_value_into(item, buf)?;
			}
		}
		Value::Record(fields, types) => {
			encode_type_children(&ValueType::Record(*types), buf)?;
			buf.extend_from_slice(&(fields.len() as u32).to_le_bytes());
			for (key, field_value) in fields {
				encode_len_prefixed(key.as_bytes(), buf);
				encode_value_into(field_value, buf)?;
			}
		}
		Value::Digest(digest) => encode_len_prefixed(&digest.encode(), buf),
	}
	Ok(())
}

fn encode_len_prefixed(bytes: &[u8], buf: &mut Vec<u8>) {
	buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
	buf.extend_from_slice(bytes);
}

pub fn decode_value(bytes: &[u8]) -> Result<Value, DecodeError> {
	let mut r = Reader::new(bytes);
	let value = decode_value_from(&mut r)?;
	if !r.is_empty() {
		return Err(DecodeError::TrailingBytes(r.remaining()));
	}
	Ok(value)
}

pub fn decode_value_from(r: &mut Reader) -> Result<Value, DecodeError> {
	let byte = r.u8()?;
	let kind = ValueKind::from_byte(byte).ok_or(DecodeError::UnknownTypeCode(byte))?;
	match kind {
		ValueKind::None => Ok(Value::None {
			inner: decode_value_type(r)?,
		}),
		ValueKind::Bool => Ok(Value::Bool(r.u8()? != 0)),
		ValueKind::Float32 => OrderedF32::try_from(r.f32()?)
			.map(Value::Float32)
			.map_err(|e| DecodeError::InvalidData(format!("invalid float32: {e}"))),
		ValueKind::Float64 => OrderedF64::try_from(r.f64()?)
			.map(Value::Float64)
			.map_err(|e| DecodeError::InvalidData(format!("invalid float64: {e}"))),
		ValueKind::Int8 => Ok(Value::Int8(r.i8()?)),
		ValueKind::Int16 => Ok(Value::Int16(r.i16()?)),
		ValueKind::Int32 => Ok(Value::Int32(r.i32()?)),
		ValueKind::Int64 => Ok(Value::Int64(r.i64()?)),
		ValueKind::Int128 => Ok(Value::Int128(r.i128()?)),
		ValueKind::Utf8 => Ok(Value::Utf8(decode_len_prefixed_str(r)?.to_string())),
		ValueKind::Uint8 => Ok(Value::Uint8(r.u8()?)),
		ValueKind::Uint16 => Ok(Value::Uint16(r.u16()?)),
		ValueKind::Uint32 => Ok(Value::Uint32(r.u32()?)),
		ValueKind::Uint64 => Ok(Value::Uint64(r.u64()?)),
		ValueKind::Uint128 => Ok(Value::Uint128(r.u128()?)),
		ValueKind::Date => {
			let days = r.i32()?;
			Date::from_days_since_epoch(days)
				.map(Value::Date)
				.ok_or_else(|| DecodeError::InvalidData(format!("invalid date: {days}")))
		}
		ValueKind::DateTime => Ok(Value::DateTime(DateTime::read_le(r.take(DateTime::ENCODED_SIZE)?))),
		ValueKind::Time => {
			let nanos = r.u64()?;
			Time::from_nanos_since_midnight(nanos)
				.map(Value::Time)
				.ok_or_else(|| DecodeError::InvalidData(format!("invalid time: {nanos}")))
		}
		ValueKind::Duration => {
			let months = r.i32()?;
			let days = r.i32()?;
			let nanos = r.i64()?;
			Duration::new(months, days, nanos)
				.map(Value::Duration)
				.map_err(|e| DecodeError::InvalidData(format!("invalid duration: {e}")))
		}
		ValueKind::IdentityId => Ok(Value::IdentityId(IdentityId::read_le(r.take(IdentityId::ENCODED_SIZE)?))),
		ValueKind::Uuid4 => Ok(Value::Uuid4(Uuid4::read_le(r.take(Uuid4::ENCODED_SIZE)?))),
		ValueKind::Uuid7 => Ok(Value::Uuid7(Uuid7::read_le(r.take(Uuid7::ENCODED_SIZE)?))),
		ValueKind::Blob => Ok(Value::Blob(Blob::new(decode_len_prefixed_bytes(r)?.to_vec()))),
		ValueKind::Decimal => {
			let precision = r.u8()?;
			let scale = r.u8()?;
			let unscaled = decode_i256(r)?;
			let checked = Precision::try_new(precision).map_err(|error| {
				DecodeError::InvalidData(format!("invalid precision {precision}: {error}"))
			})?;
			Decimal::from_parts(unscaled, scale, checked).map(Value::Decimal).ok_or_else(|| {
				DecodeError::InvalidData(format!(
					"decimal {unscaled} at scale {scale} exceeds precision {precision}"
				))
			})
		}
		ValueKind::Any => Ok(Value::Any(Box::new(decode_value_from(r)?))),
		ValueKind::DictionaryId => {
			let decoded = decode_composite_type(kind, r)?;
			let width = r.u8()?;
			let id = match width {
				1 => DictionaryEntryId::U8(r.u8()?),
				2 => DictionaryEntryId::U16(r.u16()?),
				4 => DictionaryEntryId::U32(r.u32()?),
				8 => DictionaryEntryId::U64(r.u64()?),
				16 => DictionaryEntryId::U128(r.u128()?),
				other => {
					return Err(DecodeError::InvalidData(format!(
						"invalid dictionary id width: {other}"
					)));
				}
			};
			Ok(Value::DictionaryId(id, decoded))
		}
		ValueKind::Type => Ok(Value::Type(decode_value_type(r)?)),
		ValueKind::List => {
			let element = decode_composite_type(kind, r)?;
			Ok(Value::List(decode_value_sequence(r)?, element))
		}
		ValueKind::Tuple => {
			let elements = decode_composite_type(kind, r)?;
			Ok(Value::Tuple(decode_value_sequence(r)?, elements))
		}
		ValueKind::Record => {
			let types = decode_composite_type(kind, r)?;
			let count = r.u32()?;
			let mut fields = Vec::with_capacity((count as usize).min(4096));
			for _ in 0..count {
				let key = decode_len_prefixed_str(r)?.to_string();
				fields.push((key, decode_value_from(r)?));
			}
			Ok(Value::Record(fields, types))
		}
		ValueKind::Enum => {
			let r#enum = decode_len_prefixed_str(r)?.to_string();
			Ok(Value::enum_variant(EnumVariant::new(r#enum, decode_len_prefixed_str(r)?)))
		}
		ValueKind::Digest => Digest::decode(decode_len_prefixed_bytes(r)?)
			.map(|digest| Value::Digest(Box::new(digest)))
			.map_err(|error| DecodeError::InvalidData(format!("invalid digest: {error}"))),
	}
}

fn decode_i256(r: &mut Reader) -> Result<I256, DecodeError> {
	let mut bytes = [0u8; 32];
	bytes.copy_from_slice(r.take(32)?);
	Ok(I256::from_le_bytes(bytes))
}

fn decode_composite_type(kind: ValueKind, r: &mut Reader) -> Result<TypeRef, DecodeError> {
	match decode_type_children(TypeTag::new(kind, false), r)? {
		ValueType::DictionaryId(inner)
		| ValueType::List(inner)
		| ValueType::Record(inner)
		| ValueType::Tuple(inner) => Ok(inner),
		other => panic!("kind {kind:?} decoded as the non-composite type {other}"),
	}
}

fn decode_value_sequence(r: &mut Reader) -> Result<Vec<Value>, DecodeError> {
	let count = r.u32()?;
	let mut items = Vec::with_capacity((count as usize).min(4096));
	for _ in 0..count {
		items.push(decode_value_from(r)?);
	}
	Ok(items)
}

fn decode_len_prefixed_bytes<'a>(r: &mut Reader<'a>) -> Result<&'a [u8], DecodeError> {
	let len = r.u32()? as usize;
	r.take(len)
}

fn decode_len_prefixed_str<'a>(r: &mut Reader<'a>) -> Result<&'a str, DecodeError> {
	from_utf8(decode_len_prefixed_bytes(r)?).map_err(|e| DecodeError::InvalidData(format!("invalid UTF-8: {e}")))
}

pub fn encode_params(params: &Params) -> Result<Vec<u8>, EncodeError> {
	let mut buf = Vec::new();
	match params {
		Params::None => buf.push(0),
		Params::Ordinal(values) => {
			buf.push(1);
			buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
			for value in values.iter() {
				encode_value_into(value, &mut buf)?;
			}
		}
		Params::Named(map) => {
			buf.push(2);
			buf.extend_from_slice(&(map.len() as u32).to_le_bytes());
			for (key, value) in map.iter() {
				encode_len_prefixed(key.as_bytes(), &mut buf);
				encode_value_into(value, &mut buf)?;
			}
		}
	}
	Ok(buf)
}

pub fn decode_params(bytes: &[u8]) -> Result<Params, DecodeError> {
	let mut r = Reader::new(bytes);
	let discriminant = r.u8()?;
	let params = match discriminant {
		0 => Params::None,
		1 => {
			let count = r.u32()?;
			let mut values = Vec::with_capacity((count as usize).min(4096));
			for _ in 0..count {
				values.push(decode_value_from(&mut r)?);
			}
			Params::Ordinal(values.into())
		}
		2 => {
			let count = r.u32()?;
			let mut map = HashMap::with_capacity((count as usize).min(4096));
			for _ in 0..count {
				let key = decode_len_prefixed_str(&mut r)?.to_string();
				map.insert(key, decode_value_from(&mut r)?);
			}
			Params::Named(map.into())
		}
		other => {
			return Err(DecodeError::InvalidData(format!("invalid params discriminant: {other}")));
		}
	};
	if !r.is_empty() {
		return Err(DecodeError::TrailingBytes(r.remaining()));
	}
	Ok(params)
}
