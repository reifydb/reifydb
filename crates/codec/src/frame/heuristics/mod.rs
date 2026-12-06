// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod rows;

use std::collections::HashSet;

use arrow_buffer::i256;
use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	container::{decimal_array::DecimalView, temporal_array::times, wide_int_array::wides},
};
use rows::Rows;

use crate::frame::{format::Encoding, options::CompressionLevel};

pub fn choose_encoding(data: &ColumnView<'_>, compression: CompressionLevel) -> Encoding {
	if compression == CompressionLevel::None {
		return Encoding::Plain;
	}

	if data.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	match &data.data {
		ViewData::Utf8 {
			..
		}
		| ViewData::Blob {
			..
		} => try_dict_heuristic(data),

		ViewData::Decimal(c) => match c {
			DecimalView::Decimal128(array) => try_numeric_heuristic_i128(array.values()),
			DecimalView::Decimal256(array) => try_numeric_heuristic_i256(array.values()),
		},

		ViewData::Int1(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|&v| v as i64).collect::<Vec<_>>())
		}
		ViewData::Int16(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|&v| v as i64).collect::<Vec<_>>())
		}
		ViewData::Int32(c) => try_numeric_heuristic_i32(c.values()),
		ViewData::Int64(c) => try_numeric_heuristic_i64(c.values()),
		ViewData::Int128(c) => try_numeric_heuristic_i128(&wides::<i128>(c)),
		ViewData::Uint1(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|&v| v as i64).collect::<Vec<_>>())
		}
		ViewData::Uint16(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|&v| v as i64).collect::<Vec<_>>())
		}
		ViewData::Uint32(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|&v| v as i64).collect::<Vec<_>>())
		}
		ViewData::Uint64(c) => try_numeric_heuristic_u64(c.values()),
		ViewData::Uint128(c) => try_numeric_heuristic_u128(&wides::<u128>(c)),
		ViewData::Float32(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|v| v.to_bits() as i64).collect::<Vec<_>>())
		}
		ViewData::Float64(c) => {
			try_numeric_heuristic_i64(&c.values().iter().map(|v| v.to_bits() as i64).collect::<Vec<_>>())
		}

		ViewData::Date(c) => try_numeric_heuristic_i32(c.values()),
		ViewData::DateTime(c) => try_numeric_heuristic_i64(c.values()),
		ViewData::Time(c) => {
			let raw: Vec<u64> = times(c).iter().map(|t| t.to_nanos_since_midnight()).collect();
			try_numeric_heuristic_u64(&raw)
		}

		_ => Encoding::Plain,
	}
}

fn try_dict_heuristic(data: &ColumnView<'_>) -> Encoding {
	let len = data.len();
	if len == 0 {
		return Encoding::Plain;
	}

	let rows: Vec<&[u8]> = match &data.data {
		ViewData::Utf8 {
			container,
			..
		} => (0..len).map(|i| container.value(i).as_bytes()).collect(),
		ViewData::Blob {
			container,
			..
		} => (0..len).map(|i| container.value(i)).collect(),
		_ => return Encoding::Plain,
	};

	let budget = (len / 2).min(10_000);
	let mut seen = HashSet::new();

	for row in rows {
		seen.insert(row);
		if seen.len() > budget {
			return Encoding::Plain;
		}
	}

	if seen.len() < len / 2 {
		Encoding::Dict
	} else {
		Encoding::Plain
	}
}

fn try_numeric_heuristic_i32(slice: &[i32]) -> Encoding {
	if slice.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	let run_count = count_runs_generic(slice);
	if run_count * 2 < slice.len() {
		return Encoding::Rle;
	}

	let as_i64: Vec<i64> = slice.iter().map(|&v| v as i64).collect();

	if is_monotonic_i64(&as_i64) {
		if has_constant_stride_i64(&as_i64) {
			return Encoding::DeltaRle;
		}
		return Encoding::Delta;
	}

	Encoding::Plain
}

fn try_numeric_heuristic_i64(slice: &[i64]) -> Encoding {
	if slice.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	let run_count = count_runs_generic(slice);
	if run_count * 2 < slice.len() {
		return Encoding::Rle;
	}

	if is_monotonic_i64(slice) {
		if has_constant_stride_i64(slice) {
			return Encoding::DeltaRle;
		}
		return Encoding::Delta;
	}

	Encoding::Plain
}

fn try_numeric_heuristic_u64(slice: &[u64]) -> Encoding {
	if slice.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	let run_count = count_runs_generic(slice);
	if run_count * 2 < slice.len() {
		return Encoding::Rle;
	}

	let is_asc = slice.windows(2).all(|w| w[0] <= w[1]);
	let is_desc = !is_asc && slice.windows(2).all(|w| w[0] >= w[1]);

	if is_asc || is_desc {
		let as_i64: Vec<i64> = slice.iter().map(|&v| v as i64).collect();
		if has_constant_stride_i64(&as_i64) {
			return Encoding::DeltaRle;
		}
		return Encoding::Delta;
	}

	Encoding::Plain
}

fn try_numeric_heuristic_i128(slice: &[i128]) -> Encoding {
	if slice.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	let run_count = count_runs_generic(slice);
	if run_count * 2 < slice.len() {
		return Encoding::Rle;
	}

	let is_asc = slice.windows(2).all(|w| w[0] <= w[1]);
	let is_desc = !is_asc && slice.windows(2).all(|w| w[0] >= w[1]);

	if is_asc || is_desc {
		if has_constant_stride_i128(slice) {
			return Encoding::DeltaRle;
		}
		return Encoding::Delta;
	}

	Encoding::Plain
}

fn try_numeric_heuristic_u128(slice: &[u128]) -> Encoding {
	if slice.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	let run_count = count_runs_generic(slice);
	if run_count * 2 < slice.len() {
		return Encoding::Rle;
	}

	let is_asc = slice.windows(2).all(|w| w[0] <= w[1]);
	let is_desc = !is_asc && slice.windows(2).all(|w| w[0] >= w[1]);

	if is_asc || is_desc {
		if has_constant_stride_u128(slice) {
			return Encoding::DeltaRle;
		}
		return Encoding::Delta;
	}

	Encoding::Plain
}

fn try_numeric_heuristic_i256(slice: &[i256]) -> Encoding {
	if slice.len() < Rows::MIN.rows() {
		return Encoding::Plain;
	}

	let run_count = count_runs_generic(slice);
	if run_count * 2 < slice.len() {
		return Encoding::Rle;
	}

	let is_asc = slice.windows(2).all(|w| w[0] <= w[1]);
	let is_desc = !is_asc && slice.windows(2).all(|w| w[0] >= w[1]);

	if is_asc || is_desc {
		if has_constant_stride_i256(slice) {
			return Encoding::DeltaRle;
		}
		return Encoding::Delta;
	}

	Encoding::Plain
}

fn is_monotonic_i64(slice: &[i64]) -> bool {
	let is_asc = slice.windows(2).all(|w| w[0] <= w[1]);
	if is_asc {
		return true;
	}
	slice.windows(2).all(|w| w[0] >= w[1])
}

fn has_constant_stride_i64(slice: &[i64]) -> bool {
	if slice.len() < 3 {
		return true;
	}
	let stride = slice[1].wrapping_sub(slice[0]);
	slice.windows(2).all(|w| w[1].wrapping_sub(w[0]) == stride)
}

fn has_constant_stride_i128(slice: &[i128]) -> bool {
	if slice.len() < 3 {
		return true;
	}
	let stride = slice[1].wrapping_sub(slice[0]);
	slice.windows(2).all(|w| w[1].wrapping_sub(w[0]) == stride)
}

fn has_constant_stride_u128(slice: &[u128]) -> bool {
	if slice.len() < 3 {
		return true;
	}
	let stride = slice[1].wrapping_sub(slice[0]);
	slice.windows(2).all(|w| w[1].wrapping_sub(w[0]) == stride)
}

fn has_constant_stride_i256(slice: &[i256]) -> bool {
	if slice.len() < 3 {
		return true;
	}
	let stride = slice[1].wrapping_sub(slice[0]);
	slice.windows(2).all(|w| w[1].wrapping_sub(w[0]) == stride)
}

fn count_runs_generic<T: PartialEq>(slice: &[T]) -> usize {
	if slice.is_empty() {
		return 0;
	}
	let mut runs = 1;
	for i in 1..slice.len() {
		if slice[i] != slice[i - 1] {
			runs += 1;
		}
	}
	runs
}

#[cfg(test)]
mod tests;
