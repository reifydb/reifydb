// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter;

use ethnum::I256;
use reifydb_value::{
	encoding::LeBytes,
	value::{dictionary::DictionaryEntryId, value_type::ValueType},
};

use crate::{
	error::EncodeError,
	result_set::encode::scratch::{Cells, Scratch},
	tag::ValueKind,
	value::encode_value_into,
	writer::Writer,
};

macro_rules! encode_fixed {
	($slice:expr, $ty:expr, $elem:ty) => {{
		let slice: &[$elem] = $slice;
		let mut buf = Vec::with_capacity(slice.len() * <$elem as LeBytes>::ENCODED_SIZE);
		for v in slice {
			buf.extend_from_slice(LeBytes::to_le_bytes(v).as_ref());
		}
		PlainEncoded {
			data: buf,
			offsets: vec![],
			type_code: ValueKind::of_type(&$ty).byte(),
		}
	}};
}

pub struct PlainEncoded {
	pub data: Vec<u8>,

	pub offsets: Vec<u8>,

	pub type_code: u8,
}

pub(crate) fn encode_plain(scratch: &Scratch) -> Result<PlainEncoded, EncodeError> {
	let result = match &scratch.cells {
		Cells::Bool(cells) => PlainEncoded {
			data: encode_bitvec(cells),
			offsets: vec![],
			type_code: ValueKind::Bool.byte(),
		},
		Cells::Float32(cells) => encode_fixed!(cells, ValueType::Float32, f32),
		Cells::Float64(cells) => encode_fixed!(cells, ValueType::Float64, f64),
		Cells::Int8(cells) => encode_fixed!(cells, ValueType::Int8, i8),
		Cells::Int16(cells) => encode_fixed!(cells, ValueType::Int16, i16),
		Cells::Int32(cells) => encode_fixed!(cells, ValueType::Int32, i32),
		Cells::Int64(cells) => encode_fixed!(cells, ValueType::Int64, i64),
		Cells::Int128(cells) => encode_fixed!(cells, ValueType::Int128, i128),
		Cells::Uint8(cells) => encode_fixed!(cells, ValueType::Uint8, u8),
		Cells::Uint16(cells) => encode_fixed!(cells, ValueType::Uint16, u16),
		Cells::Uint32(cells) => encode_fixed!(cells, ValueType::Uint32, u32),
		Cells::Uint64(cells) => encode_fixed!(cells, ValueType::Uint64, u64),
		Cells::Uint128(cells) => encode_fixed!(cells, ValueType::Uint128, u128),
		Cells::Date(cells) => encode_fixed!(cells, ValueType::Date, i32),
		Cells::DateTime(cells) => encode_fixed!(cells, ValueType::DateTime, i64),
		Cells::Time(cells) => encode_fixed!(cells, ValueType::Time, u64),
		Cells::Fixed {
			kind,
			bytes,
			..
		} => PlainEncoded {
			data: bytes.clone(),
			offsets: vec![],
			type_code: kind.byte(),
		},
		Cells::Utf8(cells) | Cells::Enum(cells) => {
			encode_varlen(cells.len(), |i| cells[i].as_bytes(), ValueKind::Utf8)
		}
		Cells::Blob(cells) => encode_varlen(cells.len(), |i| cells[i].as_slice(), ValueKind::Blob),
		Cells::Decimal128 {
			values,
			..
		} => encode_unscaled(values.iter().flat_map(|v| v.to_le_bytes()).collect()),
		Cells::Decimal256 {
			values,
			..
		} => encode_unscaled(values.iter().flat_map(|v: &I256| v.to_le_bytes()).collect()),
		Cells::Any(cells) => {
			let mut data = Vec::new();
			let w = &mut Writer::new(&mut data);
			for val in cells {
				encode_value_into(w, val)?;
			}
			PlainEncoded {
				data,
				offsets: vec![],
				type_code: ValueKind::Any.byte(),
			}
		}
		Cells::DictionaryId(cells) => encode_dictionary_ids(cells),
		Cells::Digest(cells) => encode_varlen(cells.len(), |i| cells[i].as_slice(), ValueKind::Digest),
	};
	Ok(result)
}

fn encode_unscaled(data: Vec<u8>) -> PlainEncoded {
	PlainEncoded {
		data,
		offsets: vec![],
		type_code: ValueKind::Decimal.byte(),
	}
}

fn encode_varlen<'a>(count: usize, get_bytes: impl Fn(usize) -> &'a [u8], kind: ValueKind) -> PlainEncoded {
	let mut offsets = Vec::with_capacity((count + 1) * 4);
	let mut data = Vec::new();
	let mut offset: u32 = 0;
	offsets.extend_from_slice(&offset.to_le_bytes());
	for i in 0..count {
		let bytes = get_bytes(i);
		data.extend_from_slice(bytes);
		offset += bytes.len() as u32;
		offsets.extend_from_slice(&offset.to_le_bytes());
	}
	PlainEncoded {
		data,
		offsets,
		type_code: kind.byte(),
	}
}

fn encode_dictionary_ids(cells: &[Option<DictionaryEntryId>]) -> PlainEncoded {
	let mut buf = Vec::new();
	if !cells.is_empty() {
		let mut disc = 1u8;
		for id in cells.iter().flatten() {
			let d = match id {
				DictionaryEntryId::U8(_) => 1u8,
				DictionaryEntryId::U16(_) => 2u8,
				DictionaryEntryId::U32(_) => 4u8,
				DictionaryEntryId::U64(_) => 8u8,
				DictionaryEntryId::U128(_) => 16u8,
			};
			if d > disc {
				disc = d;
			}
		}

		buf.push(disc);
		for cell in cells {
			if let Some(id) = cell {
				match disc {
					1 => buf.push(id.to_u128() as u8),
					2 => buf.extend_from_slice(&(id.to_u128() as u16).to_le_bytes()),
					4 => buf.extend_from_slice(&(id.to_u128() as u32).to_le_bytes()),
					8 => buf.extend_from_slice(&(id.to_u128() as u64).to_le_bytes()),
					16 => buf.extend_from_slice(&id.to_u128().to_le_bytes()),
					_ => unreachable!(),
				}
			} else {
				buf.extend(iter::repeat_n(0, disc as usize));
			}
		}
	}
	PlainEncoded {
		data: buf,
		offsets: vec![],
		type_code: ValueKind::DictionaryId.byte(),
	}
}

pub fn encode_bitvec(bits: &[bool]) -> Vec<u8> {
	let len = bits.len();
	let byte_count = len.div_ceil(8);
	let mut buf = Vec::with_capacity(byte_count);
	for i in 0..byte_count {
		let mut byte = 0u8;
		for bit in 0..8 {
			let idx = i * 8 + bit;
			if idx < len && bits[idx] {
				byte |= 1 << bit;
			}
		}
		buf.push(byte);
	}
	buf
}
