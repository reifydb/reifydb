// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, BooleanArray};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_select::filter::FilterPredicate;

use crate::{
	error::ValueError,
	util::{bitmap, kernel},
	value::{Value, value_type::ValueType},
};

pub fn get_value(array: &BooleanArray, index: usize) -> Value {
	if index < array.len() {
		Value::Boolean(array.value(index))
	} else {
		Value::none_of(ValueType::Boolean)
	}
}

pub fn as_string(array: &BooleanArray, index: usize) -> String {
	if index < array.len() {
		array.value(index).to_string()
	} else {
		"none".to_string()
	}
}

pub fn slice(array: &BooleanArray, start: usize, end: usize) -> BooleanArray {
	BooleanArray::new(
		bitmap::slice(array.values(), start, end),
		bitmap::slice_nulls(array.logical_nulls().as_ref(), start, end),
	)
}

pub fn take(array: &BooleanArray, num: usize) -> BooleanArray {
	slice(array, 0, num)
}

pub fn filter(array: &BooleanArray, mask: &BooleanBuffer) -> BooleanArray {
	filter_with(array, &kernel::predicate(mask, array.len()))
}

pub fn filter_with(array: &BooleanArray, predicate: &FilterPredicate) -> BooleanArray {
	let selected = kernel::filtered(array, predicate);
	let nulls = kernel::kept_nulls(array, &selected);
	BooleanArray::new(selected.into_parts().0, nulls)
}

pub fn reorder(array: &BooleanArray, indices: &[usize]) -> Result<BooleanArray, ValueError> {
	kernel::rows_in_range(indices, array.len())?;
	Ok(BooleanArray::new(
		bitmap::reorder(array.values(), indices),
		bitmap::reorder_nulls(array.logical_nulls().as_ref(), indices),
	))
}

pub fn attach_nulls(array: BooleanArray, nulls: Option<NullBuffer>) -> BooleanArray {
	bitmap::assert_nulls_len(nulls.as_ref(), array.len());
	let (values, _) = array.into_parts();
	BooleanArray::new(values, nulls)
}

pub fn capacity(array: &BooleanArray) -> usize {
	let buffer = array.values().inner();
	if buffer.strong_count() == 1 {
		buffer.capacity() * 8
	} else {
		array.len()
	}
}

pub fn heap_size(array: &BooleanArray) -> usize {
	capacity(array).div_ceil(8)
}

#[cfg(test)]
mod tests;
