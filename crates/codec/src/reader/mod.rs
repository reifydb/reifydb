// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	value_type::{ValueType, name_length::TypeNameLength, size::TypeSize},
};

use crate::{error::DecodeError, nesting_depth::NestingDepth, tag::TypeTag};

const SEEN_TYPES_MAX: usize = 8;

struct SeenType<'a> {
	tag: TypeTag,
	bytes: &'a [u8],
	depth: u16,
	value_type: ValueType,
}

pub struct Reader<'a> {
	bytes: &'a [u8],
	pos: usize,
	depth: u16,
	type_name_max: Option<TypeNameLength>,
	type_size_max: Option<TypeSize>,
	values_fit_type: bool,
	seen: Vec<SeenType<'a>>,
}

impl<'a> Reader<'a> {
	pub fn new(bytes: &'a [u8]) -> Self {
		Self {
			bytes,
			pos: 0,
			depth: 0,
			type_name_max: None,
			type_size_max: None,
			values_fit_type: false,
			seen: Vec::new(),
		}
	}

	pub fn from_caller(bytes: &'a [u8]) -> Self {
		Self {
			type_name_max: Some(TypeNameLength::MAX),
			type_size_max: Some(TypeSize::MAX),
			values_fit_type: true,
			..Self::new(bytes)
		}
	}

	pub fn check_type_name(&self, name: &str) -> Result<(), DecodeError> {
		match self.type_name_max {
			Some(max) if TypeNameLength::of(name) > max => Err(DecodeError::TypeNameTooLong {
				max,
			}),
			_ => Ok(()),
		}
	}

	pub fn check_type_size(&self, bytes: usize) -> Result<(), DecodeError> {
		match self.type_size_max {
			Some(max) if bytes > max.bytes() => Err(DecodeError::TypeTooLarge {
				max,
			}),
			_ => Ok(()),
		}
	}

	pub fn check_fit(&self, value: Value) -> Result<Value, DecodeError> {
		match self.values_fit_type && !value.fits_own_type() {
			true => Err(DecodeError::ValueDoesNotFitType),
			false => Ok(value),
		}
	}

	pub fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, DecodeError>) -> Result<T, DecodeError> {
		if self.depth >= NestingDepth::MAX.depth() {
			return Err(DecodeError::MaxDepthExceeded {
				offset: self.pos,
			});
		}
		self.depth += 1;
		let result = f(self);
		self.depth -= 1;
		result
	}

	pub(crate) fn remembered(
		&mut self,
		tag: TypeTag,
		decode: impl FnOnce(&mut Self) -> Result<ValueType, DecodeError>,
	) -> Result<ValueType, DecodeError> {
		let rest = &self.bytes[self.pos..];
		let hit = self
			.seen
			.iter()
			.rev()
			.find(|seen| seen.tag == tag && self.depth <= seen.depth && rest.starts_with(seen.bytes))
			.map(|seen| (seen.bytes.len(), seen.value_type.clone()));
		if let Some((len, value_type)) = hit {
			self.pos += len;
			return Ok(value_type);
		}
		let bytes = self.bytes;
		let start = self.pos;
		let value_type = decode(self)?;
		if self.seen.len() == SEEN_TYPES_MAX {
			self.seen.remove(0);
		}
		self.seen.push(SeenType {
			tag,
			bytes: &bytes[start..self.pos],
			depth: self.depth,
			value_type: value_type.clone(),
		});
		Ok(value_type)
	}

	pub fn offset(&self) -> usize {
		self.pos
	}

	pub fn remaining(&self) -> usize {
		self.bytes.len() - self.pos
	}

	pub fn is_empty(&self) -> bool {
		self.remaining() == 0
	}

	pub fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
		if self.remaining() < n {
			return Err(DecodeError::UnexpectedEof {
				expected: n,
				available: self.remaining(),
			});
		}
		let slice = &self.bytes[self.pos..self.pos + n];
		self.pos += n;
		Ok(slice)
	}

	pub fn u8(&mut self) -> Result<u8, DecodeError> {
		Ok(self.take(1)?[0])
	}

	pub fn u16(&mut self) -> Result<u16, DecodeError> {
		Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
	}

	pub fn u32(&mut self) -> Result<u32, DecodeError> {
		Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
	}

	pub fn u64(&mut self) -> Result<u64, DecodeError> {
		Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
	}

	pub fn u128(&mut self) -> Result<u128, DecodeError> {
		Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
	}

	pub fn i8(&mut self) -> Result<i8, DecodeError> {
		Ok(self.take(1)?[0] as i8)
	}

	pub fn i16(&mut self) -> Result<i16, DecodeError> {
		Ok(i16::from_le_bytes(self.take(2)?.try_into().unwrap()))
	}

	pub fn i32(&mut self) -> Result<i32, DecodeError> {
		Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
	}

	pub fn i64(&mut self) -> Result<i64, DecodeError> {
		Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
	}

	pub fn i128(&mut self) -> Result<i128, DecodeError> {
		Ok(i128::from_le_bytes(self.take(16)?.try_into().unwrap()))
	}

	pub fn f32(&mut self) -> Result<f32, DecodeError> {
		Ok(f32::from_le_bytes(self.take(4)?.try_into().unwrap()))
	}

	pub fn f64(&mut self) -> Result<f64, DecodeError> {
		Ok(f64::from_le_bytes(self.take(8)?.try_into().unwrap()))
	}
}

#[cfg(test)]
mod tests;
