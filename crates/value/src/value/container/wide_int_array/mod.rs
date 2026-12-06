// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Display, slice::ChunksExact};

use arrow_array::{Array, FixedSizeBinaryArray};
use arrow_buffer::MutableBuffer;

use crate::value::{Value, container::fixed_array, to_value::ToValue, value_type::ValueType};

pub trait WideInt: Copy + Default + ToValue {
	const WIDTH: usize;
	const VALUE_TYPE: ValueType;

	fn to_ordered(self, row: &mut [u8]);

	fn from_ordered(row: &[u8]) -> Self;
}

impl WideInt for i128 {
	const WIDTH: usize = 16;
	const VALUE_TYPE: ValueType = ValueType::Int128;

	fn to_ordered(self, row: &mut [u8]) {
		row.copy_from_slice(&self.to_be_bytes());
		row[0] ^= 0x80;
	}

	fn from_ordered(row: &[u8]) -> Self {
		let mut bytes = [0u8; Self::WIDTH];
		bytes.copy_from_slice(row);
		bytes[0] ^= 0x80;
		i128::from_be_bytes(bytes)
	}
}

impl WideInt for u128 {
	const WIDTH: usize = 16;
	const VALUE_TYPE: ValueType = ValueType::Uint128;

	fn to_ordered(self, row: &mut [u8]) {
		row.copy_from_slice(&self.to_be_bytes());
	}

	fn from_ordered(row: &[u8]) -> Self {
		let mut bytes = [0u8; Self::WIDTH];
		bytes.copy_from_slice(row);
		u128::from_be_bytes(bytes)
	}
}

fn rows<T: WideInt>(array: &FixedSizeBinaryArray) -> ChunksExact<'_, u8> {
	assert_eq!(
		array.value_length() as usize,
		T::WIDTH,
		"wide int column must hold {} byte values, found {}",
		T::WIDTH,
		array.value_length()
	);
	array.value_data()[..array.len() * T::WIDTH].chunks_exact(T::WIDTH)
}

pub fn wide_array<T: WideInt>(values: impl IntoIterator<Item = T>) -> FixedSizeBinaryArray {
	let values = values.into_iter();
	let mut buffer = MutableBuffer::with_capacity(values.size_hint().0 * T::WIDTH);
	for value in values {
		push_wide(&mut buffer, value);
	}
	fixed_array::from_buffer(T::WIDTH, buffer)
}

pub fn push_wide<T: WideInt>(buffer: &mut MutableBuffer, value: T) {
	let start = buffer.len();
	buffer.extend_zeros(T::WIDTH);
	value.to_ordered(&mut buffer.as_slice_mut()[start..]);
}

pub fn wide_at<T: WideInt>(array: &FixedSizeBinaryArray, index: usize) -> Option<T> {
	rows::<T>(array).nth(index).map(T::from_ordered)
}

pub fn wides<T: WideInt>(array: &FixedSizeBinaryArray) -> Vec<T> {
	rows::<T>(array).map(T::from_ordered).collect()
}

pub fn get_value<T: WideInt>(array: &FixedSizeBinaryArray, index: usize) -> Value {
	match wide_at::<T>(array, index) {
		Some(value) => value.to_value(),
		None => Value::none_of(T::VALUE_TYPE),
	}
}

pub fn as_string<T: WideInt + Display>(array: &FixedSizeBinaryArray, index: usize) -> String {
	match wide_at::<T>(array, index) {
		Some(value) => value.to_string(),
		None => "none".to_string(),
	}
}

#[cfg(test)]
mod tests;
