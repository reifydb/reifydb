// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod delta;
pub(crate) mod delta_rle;

use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	container::{
		decimal_array::DecimalView,
		temporal_array::{dates, datetimes, times},
		wide_int_array::wides,
	},
	value_type::ValueType,
};

use super::EncodedColumn;
use crate::{
	frame::{
		encoding::rle::{try_rle_encode, try_rle_i32, try_rle_u64},
		format::Encoding,
	},
	tag::ValueKind,
};

macro_rules! try_rle_fixed {
	($container:expr, $ty:expr, $elem_size:expr) => {
		try_rle_fixed!(slice: $container.values(), $ty, $elem_size)
	};
	(slice: $slice:expr, $ty:expr, $elem_size:expr) => {{
		let slice: &[_] = $slice;
		let encoded = try_rle_encode(slice, $elem_size, |v, buf| {
			buf.extend_from_slice(&v.to_le_bytes());
		})?;
		Some(EncodedColumn {
			type_code: ValueKind::of_type(&$ty).byte(),
			encoding: Encoding::Rle,
			flags: 0,
			nones: vec![],
			data: encoded,
			offsets: vec![],
			extra: vec![],
			row_count: 0,
		})
	}};
}

fn family<'a>(view: &ColumnView<'a>) -> Option<(ValueKind, DecimalView<'a>)> {
	match &view.data {
		ViewData::Decimal(c) => Some((ValueKind::Decimal, *c)),
		_ => None,
	}
}

fn family_column(kind: ValueKind, encoding: Encoding, data: Vec<u8>) -> EncodedColumn {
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

pub(crate) fn try_rle_fixed(view: &ColumnView<'_>) -> Option<EncodedColumn> {
	if let Some((kind, array)) = family(view) {
		let data = match array {
			DecimalView::Decimal128(a) => {
				try_rle_encode(a.values(), 16, |v, buf| buf.extend_from_slice(&v.to_le_bytes()))?
			}
			DecimalView::Decimal256(a) => {
				try_rle_encode(a.values(), 32, |v, buf| buf.extend_from_slice(&v.to_le_bytes()))?
			}
		};
		return Some(family_column(kind, Encoding::Rle, data));
	}
	match &view.data {
		ViewData::Int8(c) => try_rle_fixed!(c, ValueType::Int8, 1),
		ViewData::Int16(c) => try_rle_fixed!(c, ValueType::Int16, 2),
		ViewData::Int32(c) => try_rle_fixed!(c, ValueType::Int32, 4),
		ViewData::Int64(c) => try_rle_fixed!(c, ValueType::Int64, 8),
		ViewData::Uint8(c) => try_rle_fixed!(c, ValueType::Uint8, 1),
		ViewData::Uint16(c) => try_rle_fixed!(c, ValueType::Uint16, 2),
		ViewData::Uint32(c) => try_rle_fixed!(c, ValueType::Uint32, 4),
		ViewData::Uint64(c) => try_rle_fixed!(c, ValueType::Uint64, 8),
		ViewData::Int128(c) => try_rle_fixed!(slice: &wides::<i128>(c), ValueType::Int128, 16),
		ViewData::Uint128(c) => try_rle_fixed!(slice: &wides::<u128>(c), ValueType::Uint128, 16),
		ViewData::Float32(c) => try_rle_fixed!(c, ValueType::Float32, 4),
		ViewData::Float64(c) => try_rle_fixed!(c, ValueType::Float64, 8),
		ViewData::Date(c) => {
			let raw: Vec<i32> = dates(c).iter().map(|d| d.to_days_since_epoch()).collect();
			let encoded = try_rle_i32(&raw)?;
			Some(EncodedColumn {
				type_code: ValueKind::Date.byte(),
				encoding: Encoding::Rle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::DateTime(c) => {
			let raw: Vec<u64> = datetimes(c).iter().map(|d| d.to_nanos() as u64).collect();
			let encoded = try_rle_u64(&raw)?;
			Some(EncodedColumn {
				type_code: ValueKind::DateTime.byte(),
				encoding: Encoding::Rle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Time(c) => {
			let raw: Vec<u64> = times(c).iter().map(|t| t.to_nanos_since_midnight()).collect();
			let encoded = try_rle_u64(&raw)?;
			Some(EncodedColumn {
				type_code: ValueKind::Time.byte(),
				encoding: Encoding::Rle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		_ => None,
	}
}
