// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		identity::IdentityId,
		row_number::RowNumber,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

use super::{
	ByteSink, CONTAINER_END, DECIMAL_EXPONENT_BIAS, DECIMAL_NEGATIVE, DECIMAL_POSITIVE, DECIMAL_TERMINATOR,
	DECIMAL_ZERO, encode_bool, encode_bytes, encode_f32, encode_f64, encode_fixed, encode_i8, encode_i16,
	encode_i32, encode_i64, encode_i128, encode_u8, encode_u16, encode_u32, encode_u64, encode_u128,
	encode_u128_varint,
};
use crate::{
	key::{buf::KeyBuf, encoded::EncodedKey},
	tag::ValueKind,
	typeinfo::encode_value_type,
	unscaled::decimal_unscaled,
	writer::Writer,
};

pub(crate) fn keycode_type_descending(ty: &ValueType) -> bool {
	matches!(
		ty,
		ValueType::Bool
			| ValueType::Float32 | ValueType::Float64
			| ValueType::Int8 | ValueType::Int16
			| ValueType::Int32 | ValueType::Int64
			| ValueType::Int128 | ValueType::Uint8
			| ValueType::Uint16 | ValueType::Uint32
			| ValueType::Uint64 | ValueType::Uint128
			| ValueType::Date | ValueType::DateTime
			| ValueType::Time | ValueType::Duration
			| ValueType::Utf8 | ValueType::Blob
			| ValueType::Uuid4 | ValueType::Uuid7
			| ValueType::IdentityId
			| ValueType::Decimal { .. }
			| ValueType::DictionaryId(_)
			| ValueType::Enum(_) | ValueType::List(_)
			| ValueType::Record(_)
			| ValueType::Tuple(_)
	)
}

pub struct KeySerializer {
	buffer: KeyBuf,
}

impl KeySerializer {
	pub fn new() -> Self {
		Self {
			buffer: KeyBuf::new(),
		}
	}

	pub fn with_capacity(capacity: usize) -> Self {
		Self {
			buffer: KeyBuf::with_capacity(capacity),
		}
	}

	pub fn extend_bool(&mut self, value: bool) -> &mut Self {
		self.buffer.push(encode_bool(value));
		self
	}

	pub fn extend_f32(&mut self, value: f32) -> &mut Self {
		self.buffer.extend_from_slice(&encode_f32(value));
		self
	}

	pub fn extend_f64(&mut self, value: f64) -> &mut Self {
		self.buffer.extend_from_slice(&encode_f64(value));
		self
	}

	pub fn extend_i8<T: Into<i8>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_i8(value.into()));
		self
	}

	pub fn extend_i16<T: Into<i16>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_i16(value.into()));
		self
	}

	pub fn extend_i32<T: Into<i32>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_i32(value.into()));
		self
	}

	pub fn extend_i64<T: Into<i64>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_i64(value.into()));
		self
	}

	pub fn extend_i128<T: Into<i128>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_i128(value.into()));
		self
	}

	pub fn extend_u8<T: Into<u8>>(&mut self, value: T) -> &mut Self {
		self.buffer.push(encode_u8(value.into()));
		self
	}

	pub fn extend_u16<T: Into<u16>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_u16(value.into()));
		self
	}

	pub fn extend_u32<T: Into<u32>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_u32(value.into()));
		self
	}

	pub fn extend_u64<T: Into<u64>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_u64(value.into()));
		self
	}

	pub fn extend_u128<T: Into<u128>>(&mut self, value: T) -> &mut Self {
		self.buffer.extend_from_slice(&encode_u128(value.into()));
		self
	}

	pub fn extend_fixed<const N: usize>(&mut self, value: [u8; N]) -> &mut Self {
		self.buffer.extend_from_slice(&encode_fixed(value));
		self
	}

	pub fn extend_u128_varint<T: Into<u128>>(&mut self, value: T) -> &mut Self {
		encode_u128_varint(value.into(), &mut self.buffer);
		self
	}

	pub fn extend_bytes<T: AsRef<[u8]>>(&mut self, bytes: T) -> &mut Self {
		encode_bytes(bytes.as_ref(), &mut self.buffer);
		self
	}

	pub fn extend_str<T: AsRef<str>>(&mut self, s: T) -> &mut Self {
		self.extend_bytes(s.as_ref().as_bytes())
	}

	pub fn finish(self) -> EncodedKey {
		self.buffer.finish()
	}

	pub fn to_encoded_key(self) -> EncodedKey {
		self.buffer.finish()
	}

	pub fn extend_raw(&mut self, bytes: &[u8]) -> &mut Self {
		self.buffer.extend_from_slice(bytes);
		self
	}

	pub fn extend_kind(&mut self, kind: ValueKind) -> &mut Self {
		self.buffer.push(kind.byte());
		self
	}

	pub fn len(&self) -> usize {
		self.buffer.len()
	}

	pub(crate) fn complement_from(&mut self, start: usize) {
		for byte in &mut self.buffer.as_mut_slice()[start..] {
			*byte = !*byte;
		}
	}

	pub fn is_empty(&self) -> bool {
		self.buffer.is_empty()
	}

	pub fn extend_date(&mut self, date: &Date) -> &mut Self {
		self.extend_i32(date.to_days_since_epoch())
	}

	pub fn extend_datetime(&mut self, datetime: &DateTime) -> &mut Self {
		self.extend_i64(datetime.to_nanos())
	}

	pub fn extend_time(&mut self, time: &Time) -> &mut Self {
		self.extend_u64(time.to_nanos_since_midnight())
	}

	pub fn extend_duration(&mut self, duration: &Duration) -> &mut Self {
		self.extend_i32(duration.get_months()).extend_i32(duration.get_days()).extend_i64(duration.get_nanos())
	}

	pub fn extend_row_number(&mut self, row_number: &RowNumber) -> &mut Self {
		self.extend_u64(row_number.0)
	}

	pub fn extend_identity_id(&mut self, id: &IdentityId) -> &mut Self {
		self.extend_bytes(id.as_bytes())
	}

	pub fn extend_uuid4(&mut self, uuid: &Uuid4) -> &mut Self {
		self.extend_bytes(uuid.as_bytes())
	}

	pub fn extend_uuid7(&mut self, uuid: &Uuid7) -> &mut Self {
		self.extend_bytes(uuid.as_bytes())
	}

	pub fn extend_blob(&mut self, blob: &Blob) -> &mut Self {
		self.extend_bytes(blob.as_ref() as &[u8])
	}

	pub fn extend_decimal(
		&mut self,
		value: &Decimal,
		precision: Precision,
		scale: Scale,
	) -> Result<&mut Self, ValueError> {
		decimal_unscaled(value, precision, scale).ok_or_else(|| {
			key_error(format!(
				"decimal {value} does not fit precision {} and scale {}",
				precision.value(),
				scale.value()
			))
		})?;
		let unscaled = value.unscaled();
		if value.is_zero() {
			self.buffer.push(!DECIMAL_ZERO);
			return Ok(self);
		}
		let (sign, flip) = if unscaled.is_negative() {
			(DECIMAL_NEGATIVE, 0xff)
		} else {
			(DECIMAL_POSITIVE, 0x00)
		};
		let digits = unscaled.unsigned_abs().to_string();
		let significant = digits.trim_end_matches('0');
		let exponent = digits.len() as i16 - i16::from(value.scale());
		self.buffer.push(!sign);
		for byte in ((exponent as u16) ^ DECIMAL_EXPONENT_BIAS).to_be_bytes() {
			self.buffer.push(!(byte ^ flip));
		}
		for digit in significant.bytes() {
			self.buffer.push(!((digit - b'0' + 1) ^ flip));
		}
		self.buffer.push(!(DECIMAL_TERMINATOR ^ flip));
		Ok(self)
	}

	pub fn extend_value(&mut self, value: &Value) -> &mut Self {
		if let Err(error) = self.try_extend_value(value) {
			panic!("key serialization of a {} value failed: {error}", value.get_type());
		}
		self
	}

	pub fn try_extend_value(&mut self, value: &Value) -> Result<&mut Self, ValueError> {
		match value {
			Value::None {
				inner,
				..
			} => {
				self.buffer.push(ValueKind::None.byte());
				if ValueKind::of_type(inner) == ValueKind::Digest {
					return Err(ValueError::from(TypeError::SerdeKeycode {
						message: format!(
							"a none of type {inner} cannot be serialized in a key"
						),
					}));
				}
				self.extend_type(inner)?;
			}
			Value::Bool(b) => {
				self.buffer.push(ValueKind::Bool.byte());
				self.extend_bool(*b);
			}
			Value::Float32(f) => {
				self.buffer.push(ValueKind::Float32.byte());
				self.extend_f32(**f);
			}
			Value::Float64(f) => {
				self.buffer.push(ValueKind::Float64.byte());
				self.extend_f64(**f);
			}
			Value::Int8(i) => {
				self.buffer.push(ValueKind::Int8.byte());
				self.extend_i8(*i);
			}
			Value::Int16(i) => {
				self.buffer.push(ValueKind::Int16.byte());
				self.extend_i16(*i);
			}
			Value::Int32(i) => {
				self.buffer.push(ValueKind::Int32.byte());
				self.extend_i32(*i);
			}
			Value::Int64(i) => {
				self.buffer.push(ValueKind::Int64.byte());
				self.extend_i64(*i);
			}
			Value::Int128(i) => {
				self.buffer.push(ValueKind::Int128.byte());
				self.extend_i128(*i);
			}
			Value::Utf8(s) => {
				self.buffer.push(ValueKind::Utf8.byte());
				self.extend_str(s);
			}

			Value::Uint8(u) => {
				self.buffer.push(ValueKind::Uint8.byte());
				self.extend_u8(*u);
			}
			Value::Uint16(u) => {
				self.buffer.push(ValueKind::Uint16.byte());
				self.extend_u16(*u);
			}
			Value::Uint32(u) => {
				self.buffer.push(ValueKind::Uint32.byte());
				self.extend_u32(*u);
			}
			Value::Uint64(u) => {
				self.buffer.push(ValueKind::Uint64.byte());
				self.extend_u64(*u);
			}
			Value::Uint128(u) => {
				self.buffer.push(ValueKind::Uint128.byte());
				self.extend_u128(*u);
			}
			Value::Date(d) => {
				self.buffer.push(ValueKind::Date.byte());
				self.extend_date(d);
			}
			Value::DateTime(dt) => {
				self.buffer.push(ValueKind::DateTime.byte());
				self.extend_datetime(dt);
			}
			Value::Time(t) => {
				self.buffer.push(ValueKind::Time.byte());
				self.extend_time(t);
			}
			Value::Duration(i) => {
				self.buffer.push(ValueKind::Duration.byte());
				self.extend_duration(i);
			}
			Value::IdentityId(id) => {
				self.buffer.push(ValueKind::IdentityId.byte());
				self.extend_identity_id(id);
			}
			Value::Uuid4(uuid) => {
				self.buffer.push(ValueKind::Uuid4.byte());
				self.extend_uuid4(uuid);
			}
			Value::Uuid7(uuid) => {
				self.buffer.push(ValueKind::Uuid7.byte());
				self.extend_uuid7(uuid);
			}
			Value::Blob(b) => {
				self.buffer.push(ValueKind::Blob.byte());
				self.extend_blob(b);
			}
			Value::Decimal(d) => {
				self.buffer.push(ValueKind::Decimal.byte());
				self.extend_decimal(d, Precision::MAX, Scale::new(d.scale()))?;
			}
			Value::List(items, _) => {
				self.extend_type(&value.get_type())?;
				for item in items {
					self.try_extend_value(item)?;
				}
				self.buffer.push(CONTAINER_END);
			}
			Value::Tuple(items, _) => {
				self.extend_type(&value.get_type())?;
				for item in items {
					self.try_extend_value(item)?;
				}
				self.buffer.push(CONTAINER_END);
			}
			Value::Record(fields, _) => {
				self.extend_type(&value.get_type())?;
				for (name, value) in fields {
					self.extend_bytes(name.as_bytes());
					self.try_extend_value(value)?;
				}
				self.buffer.push(CONTAINER_END);
			}
			Value::Any(_) | Value::Type(_) => {
				return Err(ValueError::from(TypeError::SerdeKeycode {
					message: format!("a {} value cannot be serialized in a key", value.get_type()),
				}));
			}
			Value::Digest(_) => {
				return Err(ValueError::from(TypeError::SerdeKeycode {
					message: "a digest value cannot be serialized in a key".to_string(),
				}));
			}
			Value::Enum(..) => {
				return Err(ValueError::from(TypeError::SerdeKeycode {
					message: "an enum value cannot be serialized in a key".to_string(),
				}));
			}
			Value::DictionaryId(id, _) => {
				self.extend_type(&value.get_type())?;
				match id {
					DictionaryEntryId::U8(v) => {
						self.buffer.push(0x00);
						self.extend_u8(*v);
					}
					DictionaryEntryId::U16(v) => {
						self.buffer.push(0x01);
						self.extend_u16(*v);
					}
					DictionaryEntryId::U32(v) => {
						self.buffer.push(0x02);
						self.extend_u32(*v);
					}
					DictionaryEntryId::U64(v) => {
						self.buffer.push(0x03);
						self.extend_u64(*v);
					}
					DictionaryEntryId::U128(v) => {
						self.buffer.push(0x04);
						self.extend_u128(*v);
					}
				}
			}
		}
		Ok(self)
	}

	fn extend_type(&mut self, ty: &ValueType) -> Result<(), ValueError> {
		let mut encoded = Vec::new();
		encode_value_type(&mut Writer::new(&mut encoded), ty)
			.map_err(|error| key_error(format!("type {ty} cannot be written in a key: {error}")))?;
		self.buffer.extend_from_slice(&encoded);
		Ok(())
	}
}

impl Default for KeySerializer {
	fn default() -> Self {
		Self::new()
	}
}

impl ByteSink for KeySerializer {
	fn push(&mut self, byte: u8) {
		self.buffer.push(byte);
	}

	fn extend_from_slice(&mut self, slice: &[u8]) {
		self.buffer.extend_from_slice(slice);
	}
}

pub(crate) fn key_error(message: String) -> ValueError {
	ValueError::from(TypeError::SerdeKeycode {
		message,
	})
}
