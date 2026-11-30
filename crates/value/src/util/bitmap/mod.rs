// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, NullBuffer};

pub fn slice(bits: &BooleanBuffer, start: usize, end: usize) -> BooleanBuffer {
	let end = end.min(bits.len());
	let start = start.min(end);
	bits.slice(start, end - start)
}

pub fn filter(bits: &BooleanBuffer, mask: &BooleanBuffer) -> BooleanBuffer {
	let mut kept = BooleanBufferBuilder::new(mask.count_set_bits());
	for i in mask.set_indices().take_while(|&i| i < bits.len()) {
		kept.append(bits.value(i));
	}
	kept.finish()
}

pub fn reorder(bits: &BooleanBuffer, indices: &[usize]) -> BooleanBuffer {
	BooleanBuffer::collect_bool(indices.len(), |i| indices[i] < bits.len() && bits.value(indices[i]))
}

pub fn resize(bits: &BooleanBuffer, len: usize) -> BooleanBuffer {
	if bits.len() >= len {
		return bits.slice(0, len);
	}
	let mut resized = BooleanBufferBuilder::new(len);
	resized.append_buffer(bits);
	resized.append_n(len - bits.len(), false);
	resized.finish()
}

pub fn assert_nulls_len(nulls: Option<&NullBuffer>, len: usize) {
	if let Some(nulls) = nulls {
		assert_eq!(nulls.len(), len, "validity of {} rows does not match an array of {len} rows", nulls.len());
	}
}

pub fn and_nulls(left: &NullBuffer, right: &NullBuffer) -> NullBuffer {
	assert_eq!(left.len(), right.len(), "validity of {} and {} rows cannot be combined", left.len(), right.len());
	NullBuffer::new(left.inner() & right.inner())
}

pub fn slice_nulls(nulls: Option<&NullBuffer>, start: usize, end: usize) -> Option<NullBuffer> {
	nulls.map(|nulls| NullBuffer::new(slice(nulls.inner(), start, end)))
}

pub fn reorder_nulls(nulls: Option<&NullBuffer>, indices: &[usize]) -> Option<NullBuffer> {
	nulls.map(|nulls| NullBuffer::new(reorder(nulls.inner(), indices)))
}

fn clear_tail(bytes: &mut [u8], len: usize) {
	let used = len % 8;
	if used != 0
		&& let Some(last) = bytes.last_mut()
	{
		*last &= (1u8 << used) - 1;
	}
}

pub fn packed_bytes(bits: &BooleanBuffer) -> Cow<'_, [u8]> {
	let len = bits.len();
	let byte_len = len.div_ceil(8);
	if bits.offset().is_multiple_of(8) {
		let start = bits.offset() / 8;
		let bytes = &bits.values()[start..start + byte_len];
		let used = len % 8;
		if used == 0 || bytes[byte_len - 1] >> used == 0 {
			return Cow::Borrowed(bytes);
		}
	}
	let mut packed = bits.sliced().as_slice()[..byte_len].to_vec();
	clear_tail(&mut packed, len);
	Cow::Owned(packed)
}

#[cfg(test)]
mod tests;
