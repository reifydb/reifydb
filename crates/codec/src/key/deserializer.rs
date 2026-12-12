// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	value::{datetime::DateTime, identity::IdentityId, uuid::Uuid7},
};
use uuid::Uuid;

use super::{decode_fixed, decode_i64, decode_u8, decode_u16, decode_u32, decode_u64, decode_u128, decode_u128_varint};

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
}
