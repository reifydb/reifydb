// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::DecodeError,
	result_set::encoding::delta::width::{
		delta_width, encode_delta_rle_runs, encode_deltas, read_signed_delta, rle_runs,
	},
};

macro_rules! impl_delta_int {
	($ty:ident, $try_fn:ident, $try_rle_fn:ident, $dec_fn:ident, $dec_rle_fn:ident, $width:expr) => {
		pub fn $try_fn(slice: &[$ty]) -> Option<Vec<u8>> {
			if slice.len() < 2 {
				return None;
			}
			let deltas: Vec<i64> =
				slice.windows(2).map(|w| (w[1] as i64).wrapping_sub(w[0] as i64)).collect();
			let width = delta_width(&deltas);
			let delta_size = 1 + $width + (slice.len() - 1) * width;
			if delta_size >= slice.len() * $width {
				return None;
			}
			let mut buf = Vec::with_capacity(delta_size);
			buf.push(width as u8);
			buf.extend_from_slice(&slice[0].to_le_bytes());
			encode_deltas(&deltas, width, &mut buf);
			Some(buf)
		}
		pub fn $try_rle_fn(slice: &[$ty]) -> Option<Vec<u8>> {
			if slice.len() < 2 {
				return None;
			}
			let deltas: Vec<i64> =
				slice.windows(2).map(|w| (w[1] as i64).wrapping_sub(w[0] as i64)).collect();
			let width = delta_width(&deltas);
			let runs = rle_runs(&deltas);
			let drle_size = 1 + $width + runs.len() * (width + 4);
			if drle_size >= slice.len() * $width {
				return None;
			}
			let mut buf = Vec::with_capacity(drle_size);
			buf.push(width as u8);
			buf.extend_from_slice(&slice[0].to_le_bytes());
			encode_delta_rle_runs(&runs, width, &mut buf);
			Some(buf)
		}
		pub fn $dec_fn(data: &[u8], row_count: usize) -> Result<Vec<$ty>, DecodeError> {
			if row_count == 0 {
				return Ok(vec![]);
			}
			if data.len() < 1 + $width {
				return Err(DecodeError::InvalidData("delta data too short".into()));
			}
			let width = data[0] as usize;
			let mut array = [0u8; $width];
			array.copy_from_slice(&data[1..1 + $width]);
			let baseline = $ty::from_le_bytes(array);
			let mut values = Vec::with_capacity(row_count);
			values.push(baseline);
			let mut pos = 1 + $width;
			for _ in 1..row_count {
				let delta = read_signed_delta(&data[pos..], width);
				pos += width;
				let prev = *values.last().unwrap();
				values.push((prev as i64).wrapping_add(delta) as $ty);
			}
			Ok(values)
		}
		pub fn $dec_rle_fn(data: &[u8], row_count: usize) -> Result<Vec<$ty>, DecodeError> {
			if row_count == 0 {
				return Ok(vec![]);
			}
			if data.len() < 1 + $width {
				return Err(DecodeError::InvalidData("delta rle data too short".into()));
			}
			let width = data[0] as usize;
			let mut array = [0u8; $width];
			array.copy_from_slice(&data[1..1 + $width]);
			let baseline = $ty::from_le_bytes(array);
			let mut values = Vec::with_capacity(row_count);
			values.push(baseline);
			let mut pos = 1 + $width;
			while values.len() < row_count && pos + width + 4 <= data.len() {
				let delta = read_signed_delta(&data[pos..], width);
				pos += width;
				let mut count_arr = [0u8; 4];
				count_arr.copy_from_slice(&data[pos..pos + 4]);
				let count = u32::from_le_bytes(count_arr) as usize;
				pos += 4;
				for _ in 0..count {
					if values.len() >= row_count {
						break;
					}
					let prev = *values.last().unwrap();
					values.push((prev as i64).wrapping_add(delta) as $ty);
				}
			}
			if values.len() != row_count {
				return Err(DecodeError::InvalidData("delta rle count mismatch".into()));
			}
			Ok(values)
		}
	};
}

macro_rules! impl_delta_float {
	($ty:ident, $uint_ty:ident, $try_fn:ident, $try_rle_fn:ident, $dec_fn:ident, $dec_rle_fn:ident, $width:expr) => {
		pub fn $try_fn(slice: &[$ty]) -> Option<Vec<u8>> {
			if slice.len() < 2 {
				return None;
			}
			let deltas: Vec<i64> = slice
				.windows(2)
				.map(|w| (w[1].to_bits() as i64).wrapping_sub(w[0].to_bits() as i64))
				.collect();
			let width = delta_width(&deltas);
			let delta_size = 1 + $width + (slice.len() - 1) * width;
			if delta_size >= slice.len() * $width {
				return None;
			}
			let mut buf = Vec::with_capacity(delta_size);
			buf.push(width as u8);
			buf.extend_from_slice(&slice[0].to_bits().to_le_bytes());
			encode_deltas(&deltas, width, &mut buf);
			Some(buf)
		}
		pub fn $try_rle_fn(slice: &[$ty]) -> Option<Vec<u8>> {
			if slice.len() < 2 {
				return None;
			}
			let deltas: Vec<i64> = slice
				.windows(2)
				.map(|w| (w[1].to_bits() as i64).wrapping_sub(w[0].to_bits() as i64))
				.collect();
			let width = delta_width(&deltas);
			let runs = rle_runs(&deltas);
			let drle_size = 1 + $width + runs.len() * (width + 4);
			if drle_size >= slice.len() * $width {
				return None;
			}
			let mut buf = Vec::with_capacity(drle_size);
			buf.push(width as u8);
			buf.extend_from_slice(&slice[0].to_bits().to_le_bytes());
			encode_delta_rle_runs(&runs, width, &mut buf);
			Some(buf)
		}
		pub fn $dec_fn(data: &[u8], row_count: usize) -> Result<Vec<$ty>, DecodeError> {
			if row_count == 0 {
				return Ok(vec![]);
			}
			if data.len() < 1 + $width {
				return Err(DecodeError::InvalidData("delta data too short".into()));
			}
			let width = data[0] as usize;
			let mut array = [0u8; $width];
			array.copy_from_slice(&data[1..1 + $width]);
			let baseline = $uint_ty::from_le_bytes(array);
			let mut values = Vec::with_capacity(row_count);
			values.push($ty::from_bits(baseline));
			let mut pos = 1 + $width;
			for _ in 1..row_count {
				let delta = read_signed_delta(&data[pos..], width);
				pos += width;
				let prev = values.last().unwrap().to_bits();
				values.push($ty::from_bits((prev as i64).wrapping_add(delta) as $uint_ty));
			}
			Ok(values)
		}
		pub fn $dec_rle_fn(data: &[u8], row_count: usize) -> Result<Vec<$ty>, DecodeError> {
			if row_count == 0 {
				return Ok(vec![]);
			}
			if data.len() < 1 + $width {
				return Err(DecodeError::InvalidData("delta rle data too short".into()));
			}
			let width = data[0] as usize;
			let mut array = [0u8; $width];
			array.copy_from_slice(&data[1..1 + $width]);
			let baseline = $uint_ty::from_le_bytes(array);
			let mut values = Vec::with_capacity(row_count);
			values.push($ty::from_bits(baseline));
			let mut pos = 1 + $width;
			while values.len() < row_count && pos + width + 4 <= data.len() {
				let delta = read_signed_delta(&data[pos..], width);
				pos += width;
				let mut count_arr = [0u8; 4];
				count_arr.copy_from_slice(&data[pos..pos + 4]);
				let count = u32::from_le_bytes(count_arr) as usize;
				pos += 4;
				for _ in 0..count {
					if values.len() >= row_count {
						break;
					}
					let prev = values.last().unwrap().to_bits();
					values.push($ty::from_bits((prev as i64).wrapping_add(delta) as $uint_ty));
				}
			}
			if values.len() != row_count {
				return Err(DecodeError::InvalidData("delta rle count mismatch".into()));
			}
			Ok(values)
		}
	};
}

impl_delta_int!(i8, try_delta_i8, try_delta_rle_i8, decode_delta_i8, decode_delta_rle_i8, 1);
impl_delta_int!(u8, try_delta_u8, try_delta_rle_u8, decode_delta_u8, decode_delta_rle_u8, 1);
impl_delta_int!(i16, try_delta_i16, try_delta_rle_i16, decode_delta_i16, decode_delta_rle_i16, 2);
impl_delta_int!(u16, try_delta_u16, try_delta_rle_u16, decode_delta_u16, decode_delta_rle_u16, 2);
impl_delta_int!(u32, try_delta_u32, try_delta_rle_u32, decode_delta_u32, decode_delta_rle_u32, 4);

impl_delta_float!(f32, u32, try_delta_f32, try_delta_rle_f32, decode_delta_f32, decode_delta_rle_f32, 4);
impl_delta_float!(f64, u64, try_delta_f64, try_delta_rle_f64, decode_delta_f64, decode_delta_rle_f64, 8);
