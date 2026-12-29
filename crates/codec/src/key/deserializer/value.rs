// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		date::Date,
		dictionary::DictionaryEntryId,
		duration::Duration,
		enum_variant::EnumVariant,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

use super::{KeyDeserializer, key_error};
use crate::{
	key::CONTAINER_END,
	tag::{TypeTag, ValueKind},
};

impl KeyDeserializer<'_> {
	pub(crate) fn read_value(&mut self, expected: &ValueType, nested: bool) -> Result<Value, ValueError> {
		let byte = self.read_exact(1)?[0];
		let kind = ValueKind::from_byte(byte).ok_or_else(|| {
			key_error(format!("unknown value kind 0x{byte:02x} at offset {}", self.offset - 1))
		})?;
		let value = match kind {
			ValueKind::None => Value::None {
				inner: self.read_type()?,
			},
			ValueKind::Bool => match self.read_exact(1)?[0] {
				0x00 => Value::Bool(true),
				0x01 => Value::Bool(false),
				other => {
					return Err(key_error(format!(
						"invalid bool byte 0x{other:02x} at offset {}",
						self.offset - 1
					)));
				}
			},
			ValueKind::Float32 => Value::Float32(OrderedF32::try_from(self.read_f32()?)?),
			ValueKind::Float64 => Value::Float64(OrderedF64::try_from(self.read_f64()?)?),
			ValueKind::Int8 => Value::Int8(self.read_i8()?),
			ValueKind::Int16 => Value::Int16(self.read_i16()?),
			ValueKind::Int32 => Value::Int32(self.read_i32()?),
			ValueKind::Int64 => Value::Int64(self.read_i64()?),
			ValueKind::Int128 => Value::Int128(self.read_i128()?),
			ValueKind::Utf8 => Value::Utf8(self.read_str()?),
			ValueKind::Uint8 => Value::Uint8(self.read_u8()?),
			ValueKind::Uint16 => Value::Uint16(self.read_u16()?),
			ValueKind::Uint32 => Value::Uint32(self.read_u32()?),
			ValueKind::Uint64 => Value::Uint64(self.read_u64()?),
			ValueKind::Uint128 => Value::Uint128(self.read_u128()?),
			ValueKind::Date => {
				let days = self.read_i32()?;
				Value::Date(
					Date::from_days_since_epoch(days)
						.ok_or_else(|| key_error(format!("date {days} days out of range")))?,
				)
			}
			ValueKind::DateTime => Value::DateTime(self.read_datetime()?),
			ValueKind::Time => {
				let nanos = self.read_u64()?;
				Value::Time(
					Time::from_nanos_since_midnight(nanos)
						.ok_or_else(|| key_error(format!("time {nanos} nanos out of range")))?,
				)
			}
			ValueKind::Duration => {
				let months = self.read_i32()?;
				let days = self.read_i32()?;
				let nanos = self.read_i64()?;
				Value::Duration(Duration::new(months, days, nanos)?)
			}
			ValueKind::IdentityId => Value::IdentityId(self.read_identity_id()?),
			ValueKind::Uuid4 => Value::Uuid4(Uuid4::from(self.read_uuid("Uuid4", [4, 0])?)),
			ValueKind::Uuid7 => Value::Uuid7(Uuid7::from(self.read_uuid("Uuid7", [7, 0])?)),
			ValueKind::Blob => Value::Blob(Blob::new(self.read_bytes()?)),
			ValueKind::Decimal => Value::Decimal(self.read_decimal(expected)?),
			ValueKind::List | ValueKind::Tuple | ValueKind::Record | ValueKind::DictionaryId => {
				let tag = TypeTag::from_byte(byte)
					.map_err(|e| key_error(format!("invalid type tag 0x{byte:02x}: {e}")))?;
				match self.read_type_children(tag)? {
					ValueType::List(element) => {
						let mut items = Vec::new();
						while self.remaining_bytes().first() != Some(&CONTAINER_END) {
							items.push(self.read_value(&element.spec().value_type, true)?);
						}
						self.read_container_end()?;
						Value::List(items, element)
					}
					ValueType::Tuple(elements) => {
						let mut items = Vec::with_capacity(elements.elements().len());
						for element in elements.elements() {
							items.push(self.read_value(&element.value_type, true)?);
						}
						self.read_container_end()?;
						Value::Tuple(items, elements)
					}
					ValueType::Record(fields) => {
						let mut items = Vec::with_capacity(fields.fields().len());
						for (_, field) in fields.fields() {
							let name = self.read_str()?;
							items.push((name, self.read_value(&field.value_type, true)?));
						}
						self.read_container_end()?;
						Value::Record(items, fields)
					}
					ValueType::DictionaryId(decoded) => {
						let id = match self.read_exact(1)?[0] {
							0x00 => DictionaryEntryId::U8(self.read_u8()?),
							0x01 => DictionaryEntryId::U16(self.read_u16()?),
							0x02 => DictionaryEntryId::U32(self.read_u32()?),
							0x03 => DictionaryEntryId::U64(self.read_u64()?),
							0x04 => DictionaryEntryId::U128(self.read_u128()?),
							other => {
								return Err(key_error(format!(
									"invalid dictionary id width 0x{other:02x} at offset {}",
									self.offset - 1
								)));
							}
						};
						Value::DictionaryId(id, decoded)
					}
					other => {
						return Err(key_error(format!(
							"type tag 0x{byte:02x} decoded to unexpected type {other}"
						)));
					}
				}
			}
			ValueKind::Enum => {
				let variant = self.read_str()?;
				match expected {
					_ if nested => {
						return Err(key_error(format!(
							"enum variant {variant} found nested inside a container key"
						)));
					}
					ValueType::Enum(name) => {
						Value::Enum(EnumVariant::new(name.name(), variant), name.clone())
					}
					other => {
						return Err(key_error(format!(
							"enum variant {variant} found in a key of type {other}"
						)));
					}
				}
			}
			ValueKind::Any | ValueKind::Type | ValueKind::Digest => {
				return Err(key_error(format!("a {kind:?} value cannot be decoded from a key")));
			}
		};
		Ok(value)
	}
}
