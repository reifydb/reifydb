// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use ethnum::I256;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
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
		value_type::ValueType,
	},
};
use uuid::Uuid;

use crate::{
	error::DecodeError,
	key::{
		CONTAINER_END, decode_bool, decode_f32, decode_f64, decode_i8, decode_i16, decode_i32, decode_i64,
		decode_i128, decode_i256, decode_u8, decode_u16, decode_u32, decode_u64, decode_u128,
		serializer::{KeySerializer, key_error, keycode_type_descending},
		sort::SortOrder,
	},
	reader::Reader,
	tag::{TypeTag, ValueKind},
	typeinfo::{decode_type_children, decode_type_spec, decode_value_type},
	unscaled::{NARROW, decode_params, width},
};

pub fn extend_value_with_direction(
	row: &mut KeySerializer,
	value: &Value,
	key_type: &ValueType,
	direction: SortOrder,
) -> Result<(), ValueError> {
	let start = row.len();
	let descending = match value {
		Value::None {
			..
		} => {
			row.try_extend_value(&Value::None {
				inner: key_type.clone(),
			})?;
			keycode_type_descending(key_type)
		}
		Value::Enum(variant, _) => {
			row.extend_kind(ValueKind::Enum).extend_str(&variant.variant);
			keycode_type_descending(&value.get_type())
		}
		present => {
			row.try_extend_value(present)?;
			keycode_type_descending(&present.get_type())
		}
	};
	if matches!(direction, SortOrder::Asc) == descending {
		row.complement_from(start);
	}
	Ok(())
}

pub fn read_value_with_direction(
	input: &mut &[u8],
	key_type: &ValueType,
	direction: SortOrder,
) -> Result<Value, ValueError> {
	if !keycode_type_descending(key_type) {
		return Err(key_error(format!(
			"a key of type {key_type} cannot be read back: none and present values disagree on the complement"
		)));
	}
	let mut reader = DirectedReader {
		rest: input,
		mask: match direction {
			SortOrder::Asc => 0xff,
			SortOrder::Desc => 0x00,
		},
	};
	let value = reader.value()?;
	let rest = reader.rest;
	let consumed = &input[..input.len() - rest.len()];
	let mut canonical = KeySerializer::with_capacity(consumed.len());
	extend_value_with_direction(&mut canonical, &value, key_type, direction)?;
	if canonical.finish().as_slice() != consumed {
		return Err(key_error(format!(
			"non-canonical key bytes for a value of type {key_type}: {value:?} is never written this way"
		)));
	}
	*input = rest;
	Ok(value)
}

struct DirectedReader<'a> {
	rest: &'a [u8],
	mask: u8,
}

impl DirectedReader<'_> {
	fn byte(&mut self) -> Result<u8, ValueError> {
		let (first, rest) = self
			.rest
			.split_first()
			.ok_or_else(|| key_error("unexpected end of key while decoding a value".to_string()))?;
		self.rest = rest;
		Ok(first ^ self.mask)
	}

	fn array<const N: usize>(&mut self) -> Result<[u8; N], ValueError> {
		if self.rest.len() < N {
			return Err(key_error(format!(
				"unexpected end of key while decoding a value: need {N} bytes, have {}",
				self.rest.len()
			)));
		}
		let (head, rest) = self.rest.split_at(N);
		let mut bytes: [u8; N] = head.try_into()?;
		for byte in bytes.iter_mut() {
			*byte ^= self.mask;
		}
		self.rest = rest;
		Ok(bytes)
	}

	fn bytes(&mut self) -> Result<Vec<u8>, ValueError> {
		let mut result = Vec::new();
		loop {
			match self.byte()? {
				0xff => match self.byte()? {
					0x00 => result.push(0x00),
					0xff => return Ok(result),
					other => {
						return Err(key_error(format!(
							"invalid escape sequence in key: 0xff 0x{other:02x}"
						)));
					}
				},
				byte => result.push(!byte),
			}
		}
	}

	fn uuid(&mut self) -> Result<Uuid, ValueError> {
		let bytes = self.bytes()?;
		Uuid::from_slice(&bytes).map_err(|error| key_error(format!("invalid uuid in key: {error}")))
	}

	fn versioned_uuid(&mut self, version: usize) -> Result<Uuid, ValueError> {
		let uuid = self.uuid()?;
		let found = uuid.get_version_num();
		if found != version && found != 0 {
			return Err(key_error(format!("invalid uuid version {found} in key, expected {version}")));
		}
		Ok(uuid)
	}

	fn typed<T>(
		&mut self,
		decode: impl FnOnce(&mut Reader<'_>) -> Result<T, DecodeError>,
	) -> Result<T, ValueError> {
		let plain: Cow<'_, [u8]> = if self.mask == 0 {
			Cow::Borrowed(self.rest)
		} else {
			Cow::Owned(self.rest.iter().map(|byte| byte ^ self.mask).collect())
		};
		let mut reader = Reader::new(&plain);
		let decoded =
			decode(&mut reader).map_err(|error| key_error(format!("invalid type in key: {error}")))?;
		self.rest = &self.rest[reader.offset()..];
		Ok(decoded)
	}

	fn decimal(&mut self) -> Result<Decimal, ValueError> {
		let precision = decode_u8(self.byte()?);
		let scale = decode_u8(self.byte()?);
		let (precision, scale) = decode_params(precision, scale)
			.map_err(|error| key_error(format!("invalid decimal in key: {error}")))?;
		let unscaled = if width(precision) == NARROW {
			I256::new(decode_i128(self.array()?))
		} else {
			decode_i256(self.array()?)
		};
		Decimal::from_parts(unscaled, scale.value(), precision).ok_or_else(|| {
			key_error(format!(
				"decimal {unscaled} in key does not fit precision {} and scale {}",
				precision.value(),
				scale.value()
			))
		})
	}

	fn dictionary_entry_id(&mut self) -> Result<DictionaryEntryId, ValueError> {
		match self.byte()? {
			0x00 => Ok(DictionaryEntryId::U8(decode_u8(self.byte()?))),
			0x01 => Ok(DictionaryEntryId::U16(decode_u16(self.array()?))),
			0x02 => Ok(DictionaryEntryId::U32(decode_u32(self.array()?))),
			0x03 => Ok(DictionaryEntryId::U64(decode_u64(self.array()?))),
			0x04 => Ok(DictionaryEntryId::U128(decode_u128(self.array()?))),
			other => Err(key_error(format!("invalid dictionary id width 0x{other:02x} in key"))),
		}
	}

	fn items(&mut self) -> Result<Vec<Value>, ValueError> {
		let mut items = Vec::new();
		loop {
			let next = *self.rest.first().ok_or_else(|| {
				key_error("unexpected end of key while decoding a container".to_string())
			})?;
			if next ^ self.mask == CONTAINER_END {
				self.rest = &self.rest[1..];
				return Ok(items);
			}
			items.push(self.value()?);
		}
	}

	fn value(&mut self) -> Result<Value, ValueError> {
		let first = self.byte()?;
		let kind = ValueKind::from_byte(first)
			.ok_or_else(|| key_error(format!("invalid value kind 0x{first:02x} in key")))?;
		let value = match kind {
			ValueKind::None => {
				let inner = self.typed(decode_value_type)?;
				if !keycode_type_descending(&inner) {
					return Err(key_error(format!(
						"a none of type {inner} cannot be read from a key"
					)));
				}
				Value::None {
					inner,
				}
			}
			ValueKind::Bool => Value::Bool(decode_bool(self.byte()?)?),
			ValueKind::Float32 => Value::Float32(OrderedF32::try_from(decode_f32(self.array()?))?),
			ValueKind::Float64 => Value::Float64(OrderedF64::try_from(decode_f64(self.array()?))?),
			ValueKind::Int8 => Value::Int8(decode_i8(self.array()?)),
			ValueKind::Int16 => Value::Int16(decode_i16(self.array()?)),
			ValueKind::Int32 => Value::Int32(decode_i32(self.array()?)),
			ValueKind::Int64 => Value::Int64(decode_i64(self.array()?)),
			ValueKind::Int128 => Value::Int128(decode_i128(self.array()?)),
			ValueKind::Utf8 => Value::Utf8(String::from_utf8(self.bytes()?)?),
			ValueKind::Uint8 => Value::Uint8(decode_u8(self.byte()?)),
			ValueKind::Uint16 => Value::Uint16(decode_u16(self.array()?)),
			ValueKind::Uint32 => Value::Uint32(decode_u32(self.array()?)),
			ValueKind::Uint64 => Value::Uint64(decode_u64(self.array()?)),
			ValueKind::Uint128 => Value::Uint128(decode_u128(self.array()?)),
			ValueKind::Date => {
				let days = decode_i32(self.array()?);
				Value::Date(
					Date::from_days_since_epoch(days).ok_or_else(|| {
						key_error(format!("date {days} in key is out of range"))
					})?,
				)
			}
			ValueKind::DateTime => Value::DateTime(DateTime::from_nanos(decode_i64(self.array()?))),
			ValueKind::Time => {
				let nanos = decode_u64(self.array()?);
				Value::Time(
					Time::from_nanos_since_midnight(nanos).ok_or_else(|| {
						key_error(format!("time {nanos} in key is out of range"))
					})?,
				)
			}
			ValueKind::Duration => {
				let months = decode_i32(self.array()?);
				let days = decode_i32(self.array()?);
				let nanos = decode_i64(self.array()?);
				Value::Duration(Duration::new(months, days, nanos)?)
			}
			ValueKind::IdentityId => Value::IdentityId(IdentityId::new(Uuid7(self.versioned_uuid(7)?))),
			ValueKind::Uuid4 => Value::Uuid4(Uuid4(self.versioned_uuid(4)?)),
			ValueKind::Uuid7 => Value::Uuid7(Uuid7(self.versioned_uuid(7)?)),
			ValueKind::Blob => Value::Blob(Blob::new(self.bytes()?)),
			ValueKind::Decimal => Value::Decimal(self.decimal()?),
			ValueKind::DictionaryId => {
				let decoded = self.typed(decode_type_spec)?;
				Value::dictionary_id(self.dictionary_entry_id()?, decoded)
			}
			ValueKind::List | ValueKind::Tuple => {
				let container =
					self.typed(|reader| decode_type_children(TypeTag::from_byte(first)?, reader))?;
				let items = self.items()?;
				match container {
					ValueType::List(element) => Value::List(items, element),
					ValueType::Tuple(elements) if elements.elements().len() == items.len() => {
						Value::Tuple(items, elements)
					}
					other => {
						return Err(key_error(format!(
							"{} items in key do not match the container type {other}",
							items.len()
						)));
					}
				}
			}
			ValueKind::Record => {
				return Err(key_error(
					"a record value cannot be read from a key: a field name can begin with the container end byte"
						.to_string(),
				));
			}
			ValueKind::Enum | ValueKind::Any | ValueKind::Type | ValueKind::Digest => {
				return Err(key_error(format!("a {kind:?} value cannot be read from a key")));
			}
		};
		Ok(value)
	}
}
