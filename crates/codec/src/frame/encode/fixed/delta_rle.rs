// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	container::{
		decimal_array::DecimalView,
		temporal_array::{dates, datetimes, times},
		wide_int_array::wides,
	},
};

use crate::{
	frame::{
		encode::{
			EncodedColumn,
			fixed::{family, family_column},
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

pub(crate) fn try_delta_rle_fixed(view: &ColumnView<'_>) -> Option<EncodedColumn> {
	if let Some((kind, array)) = family(view) {
		let data = match array {
			DecimalView::Decimal128(a) => try_delta_rle_i128(a.values())?,
			DecimalView::Decimal256(a) => try_delta_rle_i256(a.values())?,
		};
		return Some(family_column(kind, Encoding::DeltaRle, data));
	}
	match &view.data {
		ViewData::Int1(c) => {
			let encoded = try_delta_rle_i8(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Int1.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Int16(c) => {
			let encoded = try_delta_rle_i16(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Int16.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Int32(c) => {
			let encoded = try_delta_rle_i32(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Int32.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Int64(c) => {
			let encoded = try_delta_rle_i64(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Int64.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Uint1(c) => {
			let encoded = try_delta_rle_u8(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Uint1.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Uint16(c) => {
			let encoded = try_delta_rle_u16(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Uint16.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Uint32(c) => {
			let encoded = try_delta_rle_u32(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Uint32.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Uint64(c) => {
			let encoded = try_delta_rle_u64(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Uint64.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Int128(c) => {
			let encoded = try_delta_rle_i128(&wides::<i128>(c))?;
			Some(EncodedColumn {
				type_code: ValueKind::Int128.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Uint128(c) => {
			let encoded = try_delta_rle_u128(&wides::<u128>(c))?;
			Some(EncodedColumn {
				type_code: ValueKind::Uint128.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Float32(c) => {
			let encoded = try_delta_rle_f32(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Float32.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Float64(c) => {
			let encoded = try_delta_rle_f64(c.values())?;
			Some(EncodedColumn {
				type_code: ValueKind::Float64.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::DateTime(c) => {
			let raw: Vec<i64> = datetimes(c).iter().map(|d| d.to_nanos()).collect();
			let encoded = try_delta_rle_i64(&raw)?;
			Some(EncodedColumn {
				type_code: ValueKind::DateTime.byte(),
				encoding: Encoding::DeltaRle,
				flags: 0,
				nones: vec![],
				data: encoded,
				offsets: vec![],
				extra: vec![],
				row_count: 0,
			})
		}
		ViewData::Date(c) => {
			let raw: Vec<i32> = dates(c).iter().map(|d| d.to_days_since_epoch()).collect();
			let encoded = try_delta_rle_i32(&raw)?;
			Some(EncodedColumn {
				type_code: ValueKind::Date.byte(),
				encoding: Encoding::DeltaRle,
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
			let encoded = try_delta_rle_u64(&raw)?;
			Some(EncodedColumn {
				type_code: ValueKind::Time.byte(),
				encoding: Encoding::DeltaRle,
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
