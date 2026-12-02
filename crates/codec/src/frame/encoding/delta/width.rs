// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) fn delta_width(deltas: &[i64]) -> usize {
	let min = deltas.iter().copied().min().unwrap_or(0);
	let max = deltas.iter().copied().max().unwrap_or(0);

	if min >= i8::MIN as i64 && max <= i8::MAX as i64 {
		1
	} else if min >= i16::MIN as i64 && max <= i16::MAX as i64 {
		2
	} else if min >= i32::MIN as i64 && max <= i32::MAX as i64 {
		4
	} else {
		8
	}
}

pub(crate) fn encode_deltas(deltas: &[i64], width: usize, buf: &mut Vec<u8>) {
	for &d in deltas {
		write_signed_delta(d, width, buf);
	}
}

pub(crate) fn rle_runs(deltas: &[i64]) -> Vec<(i64, u32)> {
	if deltas.is_empty() {
		return vec![];
	}
	let mut runs = Vec::new();
	let mut current = deltas[0];
	let mut count: u32 = 1;

	for &d in &deltas[1..] {
		if d == current {
			count += 1;
		} else {
			runs.push((current, count));
			current = d;
			count = 1;
		}
	}
	runs.push((current, count));
	runs
}

pub(crate) fn encode_delta_rle_runs(runs: &[(i64, u32)], width: usize, buf: &mut Vec<u8>) {
	for &(delta, count) in runs {
		write_signed_delta(delta, width, buf);
		buf.extend_from_slice(&count.to_le_bytes());
	}
}

pub(crate) fn write_signed_delta(delta: i64, width: usize, buf: &mut Vec<u8>) {
	match width {
		1 => buf.push(delta as i8 as u8),
		2 => buf.extend_from_slice(&(delta as i16).to_le_bytes()),
		4 => buf.extend_from_slice(&(delta as i32).to_le_bytes()),
		8 => buf.extend_from_slice(&delta.to_le_bytes()),
		_ => unreachable!(),
	}
}

pub(crate) fn read_signed_delta(data: &[u8], width: usize) -> i64 {
	match width {
		1 => data[0] as i8 as i64,
		2 => i16::from_le_bytes([data[0], data[1]]) as i64,
		4 => i32::from_le_bytes([data[0], data[1], data[2], data[3]]) as i64,
		8 => i64::from_le_bytes([data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7]]),
		_ => unreachable!(),
	}
}

pub(crate) fn delta_width_i128(deltas: &[i128]) -> usize {
	let min = deltas.iter().copied().min().unwrap_or(0);
	let max = deltas.iter().copied().max().unwrap_or(0);

	if min >= i8::MIN as i128 && max <= i8::MAX as i128 {
		1
	} else if min >= i16::MIN as i128 && max <= i16::MAX as i128 {
		2
	} else if min >= i32::MIN as i128 && max <= i32::MAX as i128 {
		4
	} else if min >= i64::MIN as i128 && max <= i64::MAX as i128 {
		8
	} else {
		16
	}
}

pub(crate) fn encode_deltas_i128(deltas: &[i128], width: usize, buf: &mut Vec<u8>) {
	for &d in deltas {
		write_signed_delta_i128(d, width, buf);
	}
}

pub(crate) fn rle_runs_i128(deltas: &[i128]) -> Vec<(i128, u32)> {
	if deltas.is_empty() {
		return vec![];
	}
	let mut runs = Vec::new();
	let mut current = deltas[0];
	let mut count: u32 = 1;

	for &d in &deltas[1..] {
		if d == current {
			count += 1;
		} else {
			runs.push((current, count));
			current = d;
			count = 1;
		}
	}
	runs.push((current, count));
	runs
}

pub(crate) fn encode_delta_rle_runs_i128(runs: &[(i128, u32)], width: usize, buf: &mut Vec<u8>) {
	for &(delta, count) in runs {
		write_signed_delta_i128(delta, width, buf);
		buf.extend_from_slice(&count.to_le_bytes());
	}
}

pub(crate) fn write_signed_delta_i128(delta: i128, width: usize, buf: &mut Vec<u8>) {
	match width {
		1 => buf.push(delta as i8 as u8),
		2 => buf.extend_from_slice(&(delta as i16).to_le_bytes()),
		4 => buf.extend_from_slice(&(delta as i32).to_le_bytes()),
		8 => buf.extend_from_slice(&(delta as i64).to_le_bytes()),
		16 => buf.extend_from_slice(&delta.to_le_bytes()),
		_ => unreachable!(),
	}
}

pub(crate) fn read_signed_delta_i128(data: &[u8], width: usize) -> i128 {
	match width {
		1 => data[0] as i8 as i128,
		2 => i16::from_le_bytes([data[0], data[1]]) as i128,
		4 => i32::from_le_bytes([data[0], data[1], data[2], data[3]]) as i128,
		8 => i64::from_le_bytes([data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7]])
			as i128,
		16 => i128::from_le_bytes([
			data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8], data[9],
			data[10], data[11], data[12], data[13], data[14], data[15],
		]),
		_ => unreachable!(),
	}
}
