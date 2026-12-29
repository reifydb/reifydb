// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod row_count;

use std::collections::HashSet;

use ethnum::I256;
use row_count::RowCount;

use crate::result_set::{
	encode::scratch::{Cells, Scratch},
	format::Encoding,
	options::CompressionLevel,
};

pub(crate) fn choose_encoding(scratch: &Scratch, compression: CompressionLevel) -> Encoding {
	if compression == CompressionLevel::None {
		return Encoding::Plain;
	}

	if scratch.len() < RowCount::MIN.rows() {
		return Encoding::Plain;
	}

	match &scratch.cells {
		Cells::Utf8(_) | Cells::Blob(_) => try_dict_heuristic(scratch),

		Cells::Decimal128 {
			values,
			..
		} => try_numeric_heuristic_i128(values),
		Cells::Decimal256 {
			values,
			..
		} => try_numeric_heuristic_i256(values),

		Cells::Int8(c) => try_numeric_heuristic_i64(&c.iter().map(|&v| v as i64).collect::<Vec<_>>()),
		Cells::Int16(c) => try_numeric_heuristic_i64(&c.iter().map(|&v| v as i64).collect::<Vec<_>>()),
		Cells::Int32(c) => try_numeric_heuristic_i32(c),
		Cells::Int64(c) => try_numeric_heuristic_i64(c),
		Cells::Int128(c) => try_numeric_heuristic_i128(c),
		Cells::Uint8(c) => try_numeric_heuristic_i64(&c.iter().map(|&v| v as i64).collect::<Vec<_>>()),
		Cells::Uint16(c) => try_numeric_heuristic_i64(&c.iter().map(|&v| v as i64).collect::<Vec<_>>()),
		Cells::Uint32(c) => try_numeric_heuristic_i64(&c.iter().map(|&v| v as i64).collect::<Vec<_>>()),
		Cells::Uint64(c) => try_numeric_heuristic_u64(c),
		Cells::Uint128(c) => try_numeric_heuristic_u128(c),
		Cells::Float32(c) => {
			try_numeric_heuristic_i64(&c.iter().map(|v| v.to_bits() as i64).collect::<Vec<_>>())
		}
		Cells::Float64(c) => {
			try_numeric_heuristic_i64(&c.iter().map(|v| v.to_bits() as i64).collect::<Vec<_>>())
		}

		Cells::Date(c) => try_numeric_heuristic_i32(c),
		Cells::DateTime(c) => try_numeric_heuristic_i64(c),
		Cells::Time(c) => try_numeric_heuristic_u64(c),

		_ => Encoding::Plain,
	}
}

fn try_dict_heuristic(scratch: &Scratch) -> Encoding {
	let len = scratch.len();
	if len == 0 {
		return Encoding::Plain;
	}

	let rows: Vec<&[u8]> = match &scratch.cells {
		Cells::Utf8(cells) => cells.iter().map(String::as_bytes).collect(),
		Cells::Blob(cells) => cells.iter().map(Vec::as_slice).collect(),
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
	if slice.len() < RowCount::MIN.rows() {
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
	if slice.len() < RowCount::MIN.rows() {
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
	if slice.len() < RowCount::MIN.rows() {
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
	if slice.len() < RowCount::MIN.rows() {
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
	if slice.len() < RowCount::MIN.rows() {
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

fn try_numeric_heuristic_i256(slice: &[I256]) -> Encoding {
	if slice.len() < RowCount::MIN.rows() {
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

fn has_constant_stride_i256(slice: &[I256]) -> bool {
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
