// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, marker::PhantomData};

use arrow_array::{
	FixedSizeBinaryArray,
	builder::{ArrayBuilder, FixedSizeBinaryBuilder},
};
use arrow_buffer::{Buffer, NullBuffer};
use reifydb_value::{error::ValueError, value::container::wide_int_array::WideInt};

use crate::value::column::builder::array::{append_fixed, append_fixed_array, fixed_size_builder};
#[derive(Debug)]
pub struct WideBuilder<T: WideInt> {
	builder: FixedSizeBinaryBuilder,
	marker: PhantomData<T>,
}

impl<T: WideInt> WideBuilder<T> {
	pub(crate) fn with_capacity(capacity: usize) -> Self {
		Self {
			builder: FixedSizeBinaryBuilder::with_capacity(capacity, T::WIDTH as i32),
			marker: PhantomData,
		}
	}

	pub(crate) fn from_array(array: &FixedSizeBinaryArray) -> Self {
		Self {
			builder: fixed_size_builder(array),
			marker: PhantomData,
		}
	}

	pub(crate) fn append_null(&mut self) {
		let mut row = [0u8; 16];
		T::default().to_ordered(&mut row);
		let null_row = FixedSizeBinaryArray::new(
			T::WIDTH as i32,
			Buffer::from(row[..T::WIDTH].to_vec()),
			Some(NullBuffer::new_null(1)),
		);
		append_fixed_array(&mut self.builder, &null_row)
			.expect("a null row of the builder width always appends");
	}

	pub(crate) fn append_value(&mut self, value: T) {
		let mut row = [0u8; 16];
		value.to_ordered(&mut row);
		append_fixed(&mut self.builder, &row);
	}

	pub(crate) fn append_array(&mut self, array: &FixedSizeBinaryArray) -> Result<(), ValueError> {
		append_fixed_array(&mut self.builder, array)
	}

	pub(crate) fn len(&self) -> usize {
		self.builder.len()
	}

	pub(crate) fn finish(&mut self) -> FixedSizeBinaryArray {
		self.builder.finish()
	}
}
