// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod delta;
pub(crate) mod delta_rle;

use super::{
	EncodedColumn,
	scratch::{Cells, Scratch},
};
use crate::{
	result_set::{
		encoding::rle::{try_rle_encode, try_rle_i32, try_rle_u64},
		format::Encoding,
	},
	tag::ValueKind,
};

macro_rules! rle {
	($slice:expr, $elem_size:expr) => {
		try_rle_encode($slice, $elem_size, |v, buf| buf.extend_from_slice(&v.to_le_bytes()))
	};
}

pub(crate) fn fixed_column(kind: ValueKind, encoding: Encoding, data: Vec<u8>) -> EncodedColumn {
	EncodedColumn {
		type_code: kind.byte(),
		encoding,
		flags: 0,
		nones: vec![],
		data,
		offsets: vec![],
		extra: vec![],
		row_count: 0,
	}
}

pub(crate) fn try_rle_fixed(scratch: &Scratch) -> Option<EncodedColumn> {
	let (kind, data) = match &scratch.cells {
		Cells::Decimal128 {
			values,
			..
		} => (ValueKind::Decimal, rle!(values, 16)?),
		Cells::Decimal256 {
			values,
			..
		} => (ValueKind::Decimal, rle!(values, 32)?),
		Cells::Int8(cells) => (ValueKind::Int8, rle!(cells, 1)?),
		Cells::Int16(cells) => (ValueKind::Int16, rle!(cells, 2)?),
		Cells::Int32(cells) => (ValueKind::Int32, rle!(cells, 4)?),
		Cells::Int64(cells) => (ValueKind::Int64, rle!(cells, 8)?),
		Cells::Uint8(cells) => (ValueKind::Uint8, rle!(cells, 1)?),
		Cells::Uint16(cells) => (ValueKind::Uint16, rle!(cells, 2)?),
		Cells::Uint32(cells) => (ValueKind::Uint32, rle!(cells, 4)?),
		Cells::Uint64(cells) => (ValueKind::Uint64, rle!(cells, 8)?),
		Cells::Int128(cells) => (ValueKind::Int128, rle!(cells, 16)?),
		Cells::Uint128(cells) => (ValueKind::Uint128, rle!(cells, 16)?),
		Cells::Float32(cells) => (ValueKind::Float32, rle!(cells, 4)?),
		Cells::Float64(cells) => (ValueKind::Float64, rle!(cells, 8)?),
		Cells::Date(cells) => (ValueKind::Date, try_rle_i32(cells)?),
		Cells::DateTime(cells) => (ValueKind::DateTime, rle!(cells, 8)?),
		Cells::Time(cells) => (ValueKind::Time, try_rle_u64(cells)?),
		_ => return None,
	};
	Some(fixed_column(kind, Encoding::Rle, data))
}
