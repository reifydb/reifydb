// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod narrow;
pub(crate) mod wide;
pub(crate) mod width;

use crate::{
	error::DecodeError,
	result_set::encoding::delta::width::{
		delta_width, encode_delta_rle_runs, encode_deltas, read_signed_delta, rle_runs,
	},
};

pub fn try_delta_i32(slice: &[i32]) -> Option<Vec<u8>> {
	if slice.len() < 2 {
		return None;
	}

	let deltas: Vec<i64> = slice.windows(2).map(|w| w[1] as i64 - w[0] as i64).collect();
	let width = delta_width(&deltas);

	let delta_size = 1 + 4 + (slice.len() - 1) * width;
	let plain_size = slice.len() * 4;

	if delta_size >= plain_size {
		return None;
	}

	let mut buf = Vec::with_capacity(delta_size);
	buf.push(width as u8);
	buf.extend_from_slice(&slice[0].to_le_bytes());
	encode_deltas(&deltas, width, &mut buf);
	Some(buf)
}

pub fn try_delta_i64(slice: &[i64]) -> Option<Vec<u8>> {
	if slice.len() < 2 {
		return None;
	}

	let deltas: Vec<i64> = slice.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
	let width = delta_width(&deltas);

	let delta_size = 1 + 8 + (slice.len() - 1) * width;
	let plain_size = slice.len() * 8;

	if delta_size >= plain_size {
		return None;
	}

	let mut buf = Vec::with_capacity(delta_size);
	buf.push(width as u8);
	buf.extend_from_slice(&slice[0].to_le_bytes());
	encode_deltas(&deltas, width, &mut buf);
	Some(buf)
}

pub fn try_delta_u64(slice: &[u64]) -> Option<Vec<u8>> {
	if slice.len() < 2 {
		return None;
	}

	let deltas: Vec<i64> = slice.windows(2).map(|w| (w[1] as i64).wrapping_sub(w[0] as i64)).collect();
	let width = delta_width(&deltas);

	let delta_size = 1 + 8 + (slice.len() - 1) * width;
	let plain_size = slice.len() * 8;

	if delta_size >= plain_size {
		return None;
	}

	let mut buf = Vec::with_capacity(delta_size);
	buf.push(width as u8);
	buf.extend_from_slice(&slice[0].to_le_bytes());
	encode_deltas(&deltas, width, &mut buf);
	Some(buf)
}

pub fn try_delta_rle_i32(slice: &[i32]) -> Option<Vec<u8>> {
	if slice.len() < 2 {
		return None;
	}

	let deltas: Vec<i64> = slice.windows(2).map(|w| w[1] as i64 - w[0] as i64).collect();
	let width = delta_width(&deltas);
	let runs = rle_runs(&deltas);

	let drle_size = 1 + 4 + runs.len() * (width + 4);
	let plain_size = slice.len() * 4;

	if drle_size >= plain_size {
		return None;
	}

	let mut buf = Vec::with_capacity(drle_size);
	buf.push(width as u8);
	buf.extend_from_slice(&slice[0].to_le_bytes());
	encode_delta_rle_runs(&runs, width, &mut buf);
	Some(buf)
}

pub fn try_delta_rle_i64(slice: &[i64]) -> Option<Vec<u8>> {
	if slice.len() < 2 {
		return None;
	}

	let deltas: Vec<i64> = slice.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
	let width = delta_width(&deltas);
	let runs = rle_runs(&deltas);

	let drle_size = 1 + 8 + runs.len() * (width + 4);
	let plain_size = slice.len() * 8;

	if drle_size >= plain_size {
		return None;
	}

	let mut buf = Vec::with_capacity(drle_size);
	buf.push(width as u8);
	buf.extend_from_slice(&slice[0].to_le_bytes());
	encode_delta_rle_runs(&runs, width, &mut buf);
	Some(buf)
}

pub fn try_delta_rle_u64(slice: &[u64]) -> Option<Vec<u8>> {
	if slice.len() < 2 {
		return None;
	}

	let deltas: Vec<i64> = slice.windows(2).map(|w| (w[1] as i64).wrapping_sub(w[0] as i64)).collect();
	let width = delta_width(&deltas);
	let runs = rle_runs(&deltas);

	let drle_size = 1 + 8 + runs.len() * (width + 4);
	let plain_size = slice.len() * 8;

	if drle_size >= plain_size {
		return None;
	}

	let mut buf = Vec::with_capacity(drle_size);
	buf.push(width as u8);
	buf.extend_from_slice(&slice[0].to_le_bytes());
	encode_delta_rle_runs(&runs, width, &mut buf);
	Some(buf)
}

pub fn decode_delta_i32(data: &[u8], row_count: usize) -> Result<Vec<i32>, DecodeError> {
	if row_count == 0 {
		return Ok(vec![]);
	}
	if data.len() < 5 {
		return Err(DecodeError::InvalidData("delta i32 data too short".into()));
	}

	let width = data[0] as usize;
	let baseline = i32::from_le_bytes([data[1], data[2], data[3], data[4]]);

	let mut values = Vec::with_capacity(row_count);
	values.push(baseline);

	let mut pos = 5;
	for _ in 1..row_count {
		let delta = read_signed_delta(&data[pos..], width);
		pos += width;
		let prev = *values.last().unwrap();
		values.push(prev.wrapping_add(delta as i32));
	}

	Ok(values)
}

pub fn decode_delta_i64(data: &[u8], row_count: usize) -> Result<Vec<i64>, DecodeError> {
	if row_count == 0 {
		return Ok(vec![]);
	}
	if data.len() < 9 {
		return Err(DecodeError::InvalidData("delta i64 data too short".into()));
	}

	let width = data[0] as usize;
	let baseline = i64::from_le_bytes([data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8]]);

	let mut values = Vec::with_capacity(row_count);
	values.push(baseline);

	let mut pos = 9;
	for _ in 1..row_count {
		let delta = read_signed_delta(&data[pos..], width);
		pos += width;
		let prev = *values.last().unwrap();
		values.push(prev.wrapping_add(delta));
	}

	Ok(values)
}

pub fn decode_delta_u64(data: &[u8], row_count: usize) -> Result<Vec<u64>, DecodeError> {
	if row_count == 0 {
		return Ok(vec![]);
	}
	if data.len() < 9 {
		return Err(DecodeError::InvalidData("delta u64 data too short".into()));
	}

	let width = data[0] as usize;
	let baseline = u64::from_le_bytes([data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8]]);

	let mut values = Vec::with_capacity(row_count);
	values.push(baseline);

	let mut pos = 9;
	for _ in 1..row_count {
		let delta = read_signed_delta(&data[pos..], width);
		pos += width;
		let prev = *values.last().unwrap();
		values.push((prev as i64).wrapping_add(delta) as u64);
	}

	Ok(values)
}

pub fn decode_delta_rle_i32(data: &[u8], row_count: usize) -> Result<Vec<i32>, DecodeError> {
	if row_count == 0 {
		return Ok(vec![]);
	}
	if data.len() < 5 {
		return Err(DecodeError::InvalidData("delta_rle i32 data too short".into()));
	}

	let width = data[0] as usize;
	let baseline = i32::from_le_bytes([data[1], data[2], data[3], data[4]]);

	let mut values = Vec::with_capacity(row_count);
	values.push(baseline);

	let mut pos = 5;
	while values.len() < row_count && pos + width + 4 <= data.len() {
		let delta = read_signed_delta(&data[pos..], width);
		pos += width;
		let count = u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
		pos += 4;

		for _ in 0..count {
			if values.len() >= row_count {
				break;
			}
			let prev = *values.last().unwrap();
			values.push(prev.wrapping_add(delta as i32));
		}
	}

	if values.len() != row_count {
		return Err(DecodeError::InvalidData(format!(
			"delta_rle decoded {} values but expected {}",
			values.len(),
			row_count
		)));
	}

	Ok(values)
}

pub fn decode_delta_rle_i64(data: &[u8], row_count: usize) -> Result<Vec<i64>, DecodeError> {
	if row_count == 0 {
		return Ok(vec![]);
	}
	if data.len() < 9 {
		return Err(DecodeError::InvalidData("delta_rle i64 data too short".into()));
	}

	let width = data[0] as usize;
	let baseline = i64::from_le_bytes([data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8]]);

	let mut values = Vec::with_capacity(row_count);
	values.push(baseline);

	let mut pos = 9;
	while values.len() < row_count && pos + width + 4 <= data.len() {
		let delta = read_signed_delta(&data[pos..], width);
		pos += width;
		let count = u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
		pos += 4;

		for _ in 0..count {
			if values.len() >= row_count {
				break;
			}
			let prev = *values.last().unwrap();
			values.push(prev.wrapping_add(delta));
		}
	}

	if values.len() != row_count {
		return Err(DecodeError::InvalidData(format!(
			"delta_rle decoded {} values but expected {}",
			values.len(),
			row_count
		)));
	}

	Ok(values)
}

pub fn decode_delta_rle_u64(data: &[u8], row_count: usize) -> Result<Vec<u64>, DecodeError> {
	if row_count == 0 {
		return Ok(vec![]);
	}
	if data.len() < 9 {
		return Err(DecodeError::InvalidData("delta_rle u64 data too short".into()));
	}

	let width = data[0] as usize;
	let baseline = u64::from_le_bytes([data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8]]);

	let mut values = Vec::with_capacity(row_count);
	values.push(baseline);

	let mut pos = 9;
	while values.len() < row_count && pos + width + 4 <= data.len() {
		let delta = read_signed_delta(&data[pos..], width);
		pos += width;
		let count = u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
		pos += 4;

		for _ in 0..count {
			if values.len() >= row_count {
				break;
			}
			let prev = *values.last().unwrap();
			values.push((prev as i64).wrapping_add(delta) as u64);
		}
	}

	if values.len() != row_count {
		return Err(DecodeError::InvalidData(format!(
			"delta_rle decoded {} values but expected {}",
			values.len(),
			row_count
		)));
	}

	Ok(values)
}
