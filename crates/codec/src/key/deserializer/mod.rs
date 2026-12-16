// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod decimal;
mod value;

use reifydb_value::{
	error::{TypeError, ValueError},
	value::{Value, datetime::DateTime, identity::IdentityId, uuid::Uuid7, value_type::ValueType},
};
use uuid::Uuid;

use super::{
	CONTAINER_END, decode_fixed, decode_i64, decode_u8, decode_u16, decode_u32, decode_u64, decode_u128,
	decode_u128_varint,
};
use crate::{
	key::{serializer::keycode_type_descending, sort::SortOrder},
	reader::Reader,
	tag::TypeTag,
	typeinfo::{decode_type_children, decode_value_type},
};

pub struct KeyDeserializer<'a> {
	buffer: &'a [u8],
	offset: usize,
}

impl<'a> KeyDeserializer<'a> {
	pub fn from_bytes(buffer: &'a [u8]) -> Self {
		Self {
			buffer,
			offset: 0,
		}
	}

	pub fn remaining(&self) -> usize {
		self.buffer.len().saturating_sub(self.offset)
	}

	pub fn is_empty(&self) -> bool {
		self.remaining() == 0
	}

	pub fn remaining_bytes(&self) -> &'a [u8] {
		&self.buffer[self.offset..]
	}

	fn read_exact(&mut self, count: usize) -> Result<&'a [u8], ValueError> {
		if self.remaining() < count {
			return Err(ValueError::from(TypeError::SerdeKeycode {
				message: format!(
					"unexpected end of key at offset {}: need {} bytes, have {}",
					self.offset,
					count,
					self.remaining()
				),
			}));
		}
		let start = self.offset;
		self.offset += count;
		Ok(&self.buffer[start..self.offset])
	}

	pub fn read_i64(&mut self) -> Result<i64, ValueError> {
		let bytes = self.read_exact(8)?;
		Ok(decode_i64(bytes.try_into()?))
	}

	pub fn read_u8(&mut self) -> Result<u8, ValueError> {
		let bytes = self.read_exact(1)?;
		Ok(decode_u8(bytes[0]))
	}

	pub fn read_u16(&mut self) -> Result<u16, ValueError> {
		let bytes = self.read_exact(2)?;
		Ok(decode_u16(bytes.try_into()?))
	}

	pub fn read_u32(&mut self) -> Result<u32, ValueError> {
		let bytes = self.read_exact(4)?;
		Ok(decode_u32(bytes.try_into()?))
	}

	pub fn read_u64(&mut self) -> Result<u64, ValueError> {
		let bytes = self.read_exact(8)?;
		Ok(decode_u64(bytes.try_into()?))
	}

	pub fn read_u128(&mut self) -> Result<u128, ValueError> {
		let bytes = self.read_exact(16)?;
		Ok(decode_u128(bytes.try_into()?))
	}

	pub fn read_fixed<const N: usize>(&mut self) -> Result<[u8; N], ValueError> {
		let bytes = self.read_exact(N)?;
		Ok(decode_fixed(bytes.try_into()?))
	}

	pub fn read_u128_varint(&mut self) -> Result<u128, ValueError> {
		let mut slice = &self.buffer[self.offset..];
		let u = decode_u128_varint(&mut slice)?;
		self.offset = self.buffer.len() - slice.len();
		Ok(u)
	}

	pub fn read_bytes(&mut self) -> Result<Vec<u8>, ValueError> {
		let mut result = Vec::new();
		loop {
			if self.remaining() < 1 {
				return Err(ValueError::from(TypeError::SerdeKeycode {
					message: format!(
						"unexpected end of key at offset {}: bytes not terminated",
						self.offset
					),
				}));
			}
			let byte = self.buffer[self.offset];
			self.offset += 1;

			if byte == 0xff {
				if self.remaining() < 1 {
					return Err(ValueError::from(TypeError::SerdeKeycode {
						message: format!(
							"unexpected end of key at offset {}: incomplete escape sequence",
							self.offset
						),
					}));
				}
				let next_byte = self.buffer[self.offset];
				self.offset += 1;

				if next_byte == 0x00 {
					result.push(0x00);
				} else if next_byte == 0xff {
					break;
				} else {
					return Err(ValueError::from(TypeError::SerdeKeycode {
						message: format!(
							"invalid escape sequence at offset {}: 0xff 0x{:02x}",
							self.offset - 1,
							next_byte
						),
					}));
				}
			} else {
				result.push(!byte);
			}
		}
		Ok(result)
	}

	pub fn read_str(&mut self) -> Result<String, ValueError> {
		let bytes = self.read_bytes()?;
		String::from_utf8(bytes).map_err(|e| {
			ValueError::from(TypeError::SerdeKeycode {
				message: format!("invalid UTF-8 in key at offset {}: {}", self.offset, e),
			})
		})
	}

	pub fn read_datetime(&mut self) -> Result<DateTime, ValueError> {
		let nanos = self.read_i64()?;
		Ok(DateTime::from_nanos(nanos))
	}

	pub fn read_identity_id(&mut self) -> Result<IdentityId, ValueError> {
		let bytes = self.read_bytes()?;
		let uuid = Uuid::from_slice(&bytes).map_err(|e| {
			ValueError::from(TypeError::SerdeKeycode {
				message: format!("invalid IdentityId at offset {}: {}", self.offset, e),
			})
		})?;
		let version = uuid.get_version_num();
		if version != 7 && version != 0 {
			return Err(ValueError::from(TypeError::SerdeKeycode {
				message: format!("invalid IdentityId version {} at offset {}", version, self.offset),
			}));
		}
		Ok(IdentityId::from(Uuid7::from(uuid)))
	}

	pub fn read_raw(&mut self, count: usize) -> Result<&'a [u8], ValueError> {
		self.read_exact(count)
	}

	pub(crate) fn read_i8(&mut self) -> Result<i8, ValueError> {
		Ok((!self.read_exact(1)?[0] ^ 0x80) as i8)
	}

	pub(crate) fn read_i16(&mut self) -> Result<i16, ValueError> {
		Ok((!u16::from_be_bytes(self.read_exact(2)?.try_into()?) ^ 0x8000) as i16)
	}

	pub(crate) fn read_i32(&mut self) -> Result<i32, ValueError> {
		Ok((!u32::from_be_bytes(self.read_exact(4)?.try_into()?) ^ 0x8000_0000) as i32)
	}

	pub(crate) fn read_i128(&mut self) -> Result<i128, ValueError> {
		Ok((!u128::from_be_bytes(self.read_exact(16)?.try_into()?) ^ (1u128 << 127)) as i128)
	}

	pub(crate) fn read_f32(&mut self) -> Result<f32, ValueError> {
		let encoded = u32::from_be_bytes(self.read_exact(4)?.try_into()?);
		let bits = if encoded & 0x8000_0000 != 0 {
			encoded
		} else {
			!encoded ^ 0x8000_0000
		};
		Ok(f32::from_bits(bits))
	}

	pub(crate) fn read_f64(&mut self) -> Result<f64, ValueError> {
		let encoded = u64::from_be_bytes(self.read_exact(8)?.try_into()?);
		let bits = if encoded & 0x8000_0000_0000_0000 != 0 {
			encoded
		} else {
			!encoded ^ 0x8000_0000_0000_0000
		};
		Ok(f64::from_bits(bits))
	}

	pub(crate) fn read_uuid(&mut self, kind: &str, versions: [usize; 2]) -> Result<Uuid, ValueError> {
		let bytes = self.read_bytes()?;
		let uuid = Uuid::from_slice(&bytes)
			.map_err(|e| key_error(format!("invalid {kind} at offset {}: {e}", self.offset)))?;
		if !versions.contains(&uuid.get_version_num()) {
			return Err(key_error(format!(
				"invalid {kind} version {} at offset {}",
				uuid.get_version_num(),
				self.offset
			)));
		}
		Ok(uuid)
	}

	pub(crate) fn read_type_children(&mut self, tag: TypeTag) -> Result<ValueType, ValueError> {
		let mut reader = Reader::new(self.remaining_bytes());
		let ty = decode_type_children(tag, &mut reader)
			.map_err(|e| key_error(format!("invalid type in key at offset {}: {e}", self.offset)))?;
		self.offset += reader.offset();
		Ok(ty)
	}

	pub(crate) fn read_type(&mut self) -> Result<ValueType, ValueError> {
		let mut reader = Reader::new(self.remaining_bytes());
		let ty = decode_value_type(&mut reader)
			.map_err(|e| key_error(format!("invalid type in key at offset {}: {e}", self.offset)))?;
		self.offset += reader.offset();
		Ok(ty)
	}

	pub(crate) fn read_container_end(&mut self) -> Result<(), ValueError> {
		let byte = self.read_exact(1)?[0];
		if byte != CONTAINER_END {
			return Err(key_error(format!(
				"expected container end at offset {}, found 0x{byte:02x}",
				self.offset - 1
			)));
		}
		Ok(())
	}
}

pub fn read_value_with_direction(
	bytes: &[u8],
	key_type: &ValueType,
	direction: SortOrder,
) -> Result<Value, ValueError> {
	let raw: Vec<u8> = if matches!(direction, SortOrder::Asc) == keycode_type_descending(key_type) {
		bytes.iter().map(|byte| !byte).collect()
	} else {
		bytes.to_vec()
	};
	let mut deserializer = KeyDeserializer::from_bytes(&raw);
	let value = deserializer.read_value(key_type, false)?;
	if !deserializer.is_empty() {
		return Err(key_error(format!("{} trailing bytes after key value", deserializer.remaining())));
	}
	Ok(value)
}

fn key_error(message: String) -> ValueError {
	ValueError::from(TypeError::SerdeKeycode {
		message,
	})
}
