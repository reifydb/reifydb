// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_value::{
	encoding::LeBytes,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		dictionary::DictionaryEntryId,
		value_type::ValueType,
	},
};

use crate::{
	error::EncodeError,
	tag::ValueKind,
	unscaled::{NARROW, decimal_unscaled, width},
};

pub(crate) enum Cells {
	Bool(Vec<bool>),
	Int8(Vec<i8>),
	Int16(Vec<i16>),
	Int32(Vec<i32>),
	Int64(Vec<i64>),
	Int128(Vec<i128>),
	Uint8(Vec<u8>),
	Uint16(Vec<u16>),
	Uint32(Vec<u32>),
	Uint64(Vec<u64>),
	Uint128(Vec<u128>),
	Float32(Vec<f32>),
	Float64(Vec<f64>),
	Date(Vec<i32>),
	DateTime(Vec<i64>),
	Time(Vec<u64>),
	Fixed {
		kind: ValueKind,
		width: usize,
		bytes: Vec<u8>,
	},
	Utf8(Vec<String>),
	Enum(Vec<String>),
	Blob(Vec<Vec<u8>>),
	Decimal128 {
		precision: Precision,
		scale: Scale,
		values: Vec<i128>,
	},
	Decimal256 {
		precision: Precision,
		scale: Scale,
		values: Vec<I256>,
	},
	Any(Vec<Value>),
	DictionaryId(Vec<Option<DictionaryEntryId>>),
	Digest(Vec<Vec<u8>>),
}

pub(crate) struct Scratch {
	pub(crate) cells: Cells,
	pub(crate) defined: Vec<bool>,
}

impl Scratch {
	pub(crate) fn for_type(value_type: &ValueType, capacity: usize) -> Self {
		let cells = match value_type {
			ValueType::Bool => Cells::Bool(Vec::with_capacity(capacity)),
			ValueType::Int8 => Cells::Int8(Vec::with_capacity(capacity)),
			ValueType::Int16 => Cells::Int16(Vec::with_capacity(capacity)),
			ValueType::Int32 => Cells::Int32(Vec::with_capacity(capacity)),
			ValueType::Int64 => Cells::Int64(Vec::with_capacity(capacity)),
			ValueType::Int128 => Cells::Int128(Vec::with_capacity(capacity)),
			ValueType::Uint8 => Cells::Uint8(Vec::with_capacity(capacity)),
			ValueType::Uint16 => Cells::Uint16(Vec::with_capacity(capacity)),
			ValueType::Uint32 => Cells::Uint32(Vec::with_capacity(capacity)),
			ValueType::Uint64 => Cells::Uint64(Vec::with_capacity(capacity)),
			ValueType::Uint128 => Cells::Uint128(Vec::with_capacity(capacity)),
			ValueType::Float32 => Cells::Float32(Vec::with_capacity(capacity)),
			ValueType::Float64 => Cells::Float64(Vec::with_capacity(capacity)),
			ValueType::Date => Cells::Date(Vec::with_capacity(capacity)),
			ValueType::DateTime => Cells::DateTime(Vec::with_capacity(capacity)),
			ValueType::Time => Cells::Time(Vec::with_capacity(capacity)),
			ValueType::Duration | ValueType::IdentityId | ValueType::Uuid4 | ValueType::Uuid7 => {
				Cells::Fixed {
					kind: ValueKind::of_type(value_type),
					width: 16,
					bytes: Vec::with_capacity(capacity * 16),
				}
			}
			ValueType::Utf8 => Cells::Utf8(Vec::with_capacity(capacity)),
			ValueType::Enum(_) => Cells::Enum(Vec::with_capacity(capacity)),
			ValueType::Blob => Cells::Blob(Vec::with_capacity(capacity)),
			ValueType::Decimal {
				precision,
				scale,
			} => match width(*precision) == NARROW {
				true => Cells::Decimal128 {
					precision: *precision,
					scale: *scale,
					values: Vec::with_capacity(capacity),
				},
				false => Cells::Decimal256 {
					precision: *precision,
					scale: *scale,
					values: Vec::with_capacity(capacity),
				},
			},
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) => {
				Cells::Any(Vec::with_capacity(capacity))
			}
			ValueType::DictionaryId(_) => Cells::DictionaryId(Vec::with_capacity(capacity)),
			ValueType::Digest {
				..
			} => Cells::Digest(Vec::with_capacity(capacity)),
		};
		Self {
			cells,
			defined: Vec::with_capacity(capacity),
		}
	}

	pub(crate) fn len(&self) -> usize {
		self.defined.len()
	}

	pub(crate) fn push(&mut self, value: Value) -> Result<(), EncodeError> {
		if let (
			Cells::Any(cells),
			none @ Value::None {
				..
			},
		) = (&mut self.cells, &value)
		{
			cells.push(none.clone());
			self.defined.push(false);
			return Ok(());
		}
		if let Value::None {
			..
		} = value
		{
			self.push_none_slot();
			self.defined.push(false);
			return Ok(());
		}
		match (&mut self.cells, value) {
			(Cells::Bool(cells), Value::Bool(value)) => cells.push(value),
			(Cells::Int8(cells), Value::Int8(value)) => cells.push(value),
			(Cells::Int16(cells), Value::Int16(value)) => cells.push(value),
			(Cells::Int32(cells), Value::Int32(value)) => cells.push(value),
			(Cells::Int64(cells), Value::Int64(value)) => cells.push(value),
			(Cells::Int128(cells), Value::Int128(value)) => cells.push(value),
			(Cells::Uint8(cells), Value::Uint8(value)) => cells.push(value),
			(Cells::Uint16(cells), Value::Uint16(value)) => cells.push(value),
			(Cells::Uint32(cells), Value::Uint32(value)) => cells.push(value),
			(Cells::Uint64(cells), Value::Uint64(value)) => cells.push(value),
			(Cells::Uint128(cells), Value::Uint128(value)) => cells.push(value),
			(Cells::Float32(cells), Value::Float32(value)) => cells.push(value.value()),
			(Cells::Float64(cells), Value::Float64(value)) => cells.push(value.value()),
			(Cells::Date(cells), Value::Date(value)) => cells.push(value.to_days_since_epoch()),
			(Cells::DateTime(cells), Value::DateTime(value)) => cells.push(value.to_nanos()),
			(Cells::Time(cells), Value::Time(value)) => cells.push(value.to_nanos_since_midnight()),
			(
				Cells::Fixed {
					bytes,
					..
				},
				Value::Duration(value),
			) => bytes.extend_from_slice(&LeBytes::to_le_bytes(&value)),
			(
				Cells::Fixed {
					bytes,
					..
				},
				Value::IdentityId(value),
			) => bytes.extend_from_slice(&LeBytes::to_le_bytes(&value)),
			(
				Cells::Fixed {
					bytes,
					..
				},
				Value::Uuid4(value),
			) => bytes.extend_from_slice(&LeBytes::to_le_bytes(&value)),
			(
				Cells::Fixed {
					bytes,
					..
				},
				Value::Uuid7(value),
			) => bytes.extend_from_slice(&LeBytes::to_le_bytes(&value)),
			(Cells::Utf8(cells), Value::Utf8(value)) => cells.push(value),
			(Cells::Utf8(cells), Value::Enum(value, _)) => cells.push(value.variant),
			(Cells::Enum(cells), Value::Enum(value, _)) => cells.push(value.variant),
			(Cells::Enum(cells), Value::Utf8(value)) => cells.push(value),
			(Cells::Blob(cells), Value::Blob(value)) => cells.push(value.as_bytes().to_vec()),
			(
				Cells::Decimal128 {
					precision,
					scale,
					values,
				},
				Value::Decimal(value),
			) => {
				let unscaled = decimal_unscaled(&value, *precision, *scale)
					.and_then(|unscaled| i128::try_from(unscaled).ok())
					.ok_or_else(|| {
						EncodeError::UnsupportedType(format!(
							"decimal {value} does not fit precision {precision} scale {scale}"
						))
					})?;
				values.push(unscaled);
			}
			(
				Cells::Decimal256 {
					precision,
					scale,
					values,
				},
				Value::Decimal(value),
			) => {
				let unscaled = decimal_unscaled(&value, *precision, *scale).ok_or_else(|| {
					EncodeError::UnsupportedType(format!(
						"decimal {value} does not fit precision {precision} scale {scale}"
					))
				})?;
				values.push(unscaled);
			}
			(Cells::Any(cells), value) => cells.push(value),
			(Cells::DictionaryId(cells), Value::DictionaryId(value, _)) => cells.push(Some(value)),
			(Cells::Digest(cells), Value::Digest(value)) => cells.push(value.encode()),
			(_, value) => {
				return Err(EncodeError::UnsupportedType(format!(
					"a {} value in a wire column of another type",
					value.get_type()
				)));
			}
		}
		self.defined.push(true);
		Ok(())
	}

	fn push_none_slot(&mut self) {
		match &mut self.cells {
			Cells::Int8(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Int16(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Int32(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Int64(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Int128(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Uint8(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Uint16(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Uint32(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Uint64(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Uint128(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Date(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::DateTime(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			Cells::Time(cells) => cells.push(cells.last().copied().unwrap_or_default()),
			_ => self.push_zero(),
		}
	}

	fn push_zero(&mut self) {
		match &mut self.cells {
			Cells::Bool(cells) => cells.push(false),
			Cells::Int8(cells) => cells.push(0),
			Cells::Int16(cells) => cells.push(0),
			Cells::Int32(cells) => cells.push(0),
			Cells::Int64(cells) => cells.push(0),
			Cells::Int128(cells) => cells.push(0),
			Cells::Uint8(cells) => cells.push(0),
			Cells::Uint16(cells) => cells.push(0),
			Cells::Uint32(cells) => cells.push(0),
			Cells::Uint64(cells) => cells.push(0),
			Cells::Uint128(cells) => cells.push(0),
			Cells::Float32(cells) => cells.push(0.0),
			Cells::Float64(cells) => cells.push(0.0),
			Cells::Date(cells) => cells.push(0),
			Cells::DateTime(cells) => cells.push(0),
			Cells::Time(cells) => cells.push(0),
			Cells::Fixed {
				width,
				bytes,
				..
			} => bytes.resize(bytes.len() + *width, 0),
			Cells::Utf8(cells) => cells.push(String::new()),
			Cells::Enum(cells) => cells.push(String::new()),
			Cells::Blob(cells) => cells.push(Vec::new()),
			Cells::Decimal128 {
				values,
				..
			} => values.push(0),
			Cells::Decimal256 {
				values,
				..
			} => values.push(I256::ZERO),
			Cells::Any(cells) => cells.push(Value::none()),
			Cells::DictionaryId(cells) => cells.push(None),
			Cells::Digest(cells) => cells.push(Vec::new()),
		}
	}
}
