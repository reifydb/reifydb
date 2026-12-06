// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::broadcast::row_of;
use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	container::{decimal_array::decimal_at, wide_int_array::wide_at},
};

pub(crate) fn numeric_to_f64(data: &ColumnView, i: usize) -> Option<f64> {
	let i = row_of(data.len(), i);
	match &data.data {
		ViewData::Int8(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int16(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int32(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int64(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Int128(c) => wide_at::<i128>(c, i).map(|v| v as f64),
		ViewData::Uint8(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint16(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint32(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint64(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Uint128(c) => wide_at::<u128>(c, i).map(|v| v as f64),
		ViewData::Float32(c) => c.values().get(i).map(|&v| v as f64),
		ViewData::Float64(c) => c.values().get(i).copied(),
		ViewData::Decimal(c) => decimal_at(c, i).map(|v| v.to_f64()),
		_ => None,
	}
}
