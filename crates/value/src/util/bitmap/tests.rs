// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use arrow_buffer::BooleanBuffer;

use super::{filter, packed_bytes, reorder, slice};

fn pattern(len: usize) -> Vec<bool> {
	(0..len).map(|i| i % 3 != 1).collect()
}

fn bits_of(bits: &BooleanBuffer) -> Vec<bool> {
	bits.iter().collect()
}

#[test]
fn slice_clamps_out_of_range_bounds() {
	let bits = BooleanBuffer::from(pattern(10));
	let tail = slice(&bits, 4, 100);
	assert_eq!(tail.len(), 6);
	assert_eq!(bits_of(&tail), pattern(10)[4..].to_vec());
	assert_eq!(slice(&bits, 12, 20).len(), 0);
}

#[test]
fn slice_takes_end_not_length_as_its_second_argument() {
	let bits = BooleanBuffer::from(pattern(10));
	let mid = slice(&bits, 2, 5);
	assert_eq!(mid.len(), 3);
	assert_eq!(bits_of(&mid), pattern(10)[2..5].to_vec());
}

#[test]
fn slice_with_start_past_end_is_empty() {
	let bits = BooleanBuffer::from(pattern(10));
	assert_eq!(slice(&bits, 7, 3).len(), 0);
	assert_eq!(slice(&bits, 30, 20).len(), 0);
}

#[test]
fn filter_short_mask_drops_the_tail_and_long_mask_is_ignored_past_len() {
	let bits = BooleanBuffer::from(vec![true, false, true, true]);
	let short = filter(&bits, &BooleanBuffer::from(vec![true, true]));
	assert_eq!(bits_of(&short), vec![true, false]);
	let long = filter(&bits, &BooleanBuffer::from(vec![false, true, false, true, true, true]));
	assert_eq!(bits_of(&long), vec![false, true]);
}

#[test]
fn reorder_out_of_range_gives_false() {
	let bits = BooleanBuffer::from(vec![true, true]);
	assert_eq!(bits_of(&reorder(&bits, &[1, 5, 0])), vec![true, false, true]);
}

#[test]
fn packed_bytes_of_a_view_have_a_zero_tail() {
	let bits = BooleanBuffer::new_set(16);
	assert_eq!(packed_bytes(&slice(&bits, 3, 9)).as_ref(), &[0b0011_1111]);
	let aligned = slice(&bits, 8, 13);
	assert_eq!(packed_bytes(&aligned).as_ref(), &[0b0001_1111]);
	assert!(matches!(packed_bytes(&aligned), Cow::Owned(_)));
}

#[test]
fn packed_bytes_after_not_have_a_zero_tail() {
	let bits = BooleanBuffer::from(vec![true, false, true]);
	let inverted = !&bits;
	assert_eq!(packed_bytes(&inverted).as_ref(), &[0b0000_0010]);
}

#[test]
fn packed_bytes_borrow_a_clean_buffer() {
	let bits = BooleanBuffer::from(pattern(12));
	let packed = packed_bytes(&bits);
	assert!(matches!(packed, Cow::Borrowed(_)));
	assert_eq!(packed.len(), 2);
}
