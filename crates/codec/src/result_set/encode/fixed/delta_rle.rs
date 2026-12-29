// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	result_set::{
		encode::{
			EncodedColumn,
			fixed::fixed_column,
			scratch::{Cells, Scratch},
		},
		encoding::delta::{
			narrow::{
				try_delta_rle_f32, try_delta_rle_f64, try_delta_rle_i8, try_delta_rle_i16,
				try_delta_rle_u8, try_delta_rle_u16, try_delta_rle_u32,
			},
			try_delta_rle_i32, try_delta_rle_i64, try_delta_rle_u64,
			wide::{try_delta_rle_i128, try_delta_rle_i256, try_delta_rle_u128},
		},
		format::Encoding,
	},
	tag::ValueKind,
};

pub(crate) fn try_delta_rle_fixed(scratch: &Scratch) -> Option<EncodedColumn> {
	let (kind, data) = match &scratch.cells {
		Cells::Decimal128 {
			values,
			..
		} => (ValueKind::Decimal, try_delta_rle_i128(values)?),
		Cells::Decimal256 {
			values,
			..
		} => (ValueKind::Decimal, try_delta_rle_i256(values)?),
		Cells::Int8(cells) => (ValueKind::Int8, try_delta_rle_i8(cells)?),
		Cells::Int16(cells) => (ValueKind::Int16, try_delta_rle_i16(cells)?),
		Cells::Int32(cells) => (ValueKind::Int32, try_delta_rle_i32(cells)?),
		Cells::Int64(cells) => (ValueKind::Int64, try_delta_rle_i64(cells)?),
		Cells::Uint8(cells) => (ValueKind::Uint8, try_delta_rle_u8(cells)?),
		Cells::Uint16(cells) => (ValueKind::Uint16, try_delta_rle_u16(cells)?),
		Cells::Uint32(cells) => (ValueKind::Uint32, try_delta_rle_u32(cells)?),
		Cells::Uint64(cells) => (ValueKind::Uint64, try_delta_rle_u64(cells)?),
		Cells::Int128(cells) => (ValueKind::Int128, try_delta_rle_i128(cells)?),
		Cells::Uint128(cells) => (ValueKind::Uint128, try_delta_rle_u128(cells)?),
		Cells::Float32(cells) => (ValueKind::Float32, try_delta_rle_f32(cells)?),
		Cells::Float64(cells) => (ValueKind::Float64, try_delta_rle_f64(cells)?),
		Cells::Date(cells) => (ValueKind::Date, try_delta_rle_i32(cells)?),
		Cells::DateTime(cells) => (ValueKind::DateTime, try_delta_rle_i64(cells)?),
		Cells::Time(cells) => (ValueKind::Time, try_delta_rle_u64(cells)?),
		_ => return None,
	};
	Some(fixed_column(kind, Encoding::DeltaRle, data))
}
