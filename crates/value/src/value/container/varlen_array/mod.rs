// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use arrow_array::{
	Array, GenericByteArray, LargeBinaryArray, LargeStringArray, builder::GenericByteBuilder, types::ByteArrayType,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer};
use arrow_select::filter::FilterPredicate;

use crate::{
	error::ValueError,
	util::{bitmap, kernel},
	value::{Value, blob::Blob, value_type::ValueType},
};

pub fn get<T>(array: &GenericByteArray<T>, index: usize) -> Option<&T::Native>
where
	T: ByteArrayType<Offset = i64>,
{
	if index < array.len() {
		Some(array.value(index))
	} else {
		None
	}
}

fn row_bytes<T>(array: &GenericByteArray<T>, index: usize) -> &[u8]
where
	T: ByteArrayType<Offset = i64>,
{
	<T::Native as AsRef<[u8]>>::as_ref(array.value(index))
}

pub fn equals<T>(left: &GenericByteArray<T>, right: &GenericByteArray<T>) -> bool
where
	T: ByteArrayType<Offset = i64>,
{
	left.len() == right.len() && (0..left.len()).all(|i| row_bytes(left, i) == row_bytes(right, i))
}

pub fn empty<T>() -> GenericByteArray<T>
where
	T: ByteArrayType<Offset = i64>,
{
	GenericByteArray::new(OffsetBuffer::new_empty(), Buffer::from_vec(Vec::<u8>::new()), None)
}

fn data_byte_len<T>(array: &GenericByteArray<T>) -> usize
where
	T: ByteArrayType<Offset = i64>,
{
	let offsets = array.value_offsets();
	(offsets[offsets.len() - 1] - offsets[0]) as usize
}

pub fn compact_parts<T>(array: &GenericByteArray<T>) -> (&[u8], Cow<'_, [i64]>)
where
	T: ByteArrayType<Offset = i64>,
{
	let offsets = array.value_offsets();
	let first = offsets[0];
	let last = offsets[offsets.len() - 1];
	let data = &array.value_data()[first as usize..last as usize];
	let offsets = if first == 0 {
		Cow::Borrowed(offsets)
	} else {
		Cow::Owned(offsets.iter().map(|offset| offset - first).collect())
	};
	(data, offsets)
}

pub fn slice<T>(array: &GenericByteArray<T>, start: usize, end: usize) -> GenericByteArray<T>
where
	T: ByteArrayType<Offset = i64>,
{
	let len = array.len();
	let start = start.min(len);
	let end = end.min(len);
	if start >= end {
		return attach_nulls(empty(), bitmap::slice_nulls(array.logical_nulls().as_ref(), start, end));
	}
	array.slice(start, end - start)
}

pub fn take<T>(array: &GenericByteArray<T>, num: usize) -> GenericByteArray<T>
where
	T: ByteArrayType<Offset = i64>,
{
	slice(array, 0, num)
}

pub fn filter<T>(array: &GenericByteArray<T>, mask: &BooleanBuffer) -> GenericByteArray<T>
where
	T: ByteArrayType<Offset = i64>,
{
	filter_with(array, &kernel::predicate(mask, array.len()))
}

pub fn filter_with<T>(array: &GenericByteArray<T>, predicate: &FilterPredicate) -> GenericByteArray<T>
where
	T: ByteArrayType<Offset = i64>,
{
	let selected = kernel::filtered(array, predicate);
	let nulls = kernel::kept_nulls(array, &selected);
	attach_nulls(selected, nulls)
}

pub fn reorder<T>(array: &GenericByteArray<T>, indices: &[usize]) -> Result<GenericByteArray<T>, ValueError>
where
	T: ByteArrayType<Offset = i64>,
{
	kernel::rows_in_range(indices, array.len())?;
	let mut builder = GenericByteBuilder::<T>::with_capacity(indices.len(), data_byte_len(array));
	for &idx in indices {
		builder.append_value(array.value(idx));
	}
	Ok(attach_nulls(builder.finish(), bitmap::reorder_nulls(array.logical_nulls().as_ref(), indices)))
}

pub fn attach_nulls<T>(array: GenericByteArray<T>, nulls: Option<NullBuffer>) -> GenericByteArray<T>
where
	T: ByteArrayType<Offset = i64>,
{
	bitmap::assert_nulls_len(nulls.as_ref(), array.len());
	let (offsets, values, _) = array.into_parts();
	// SAFETY: offsets and values come from a valid array of this type, and the validity length matches its rows.
	unsafe { GenericByteArray::new_unchecked(offsets, values, nulls) }
}

pub fn capacity<T>(array: &GenericByteArray<T>) -> usize
where
	T: ByteArrayType<Offset = i64>,
{
	let offsets = array.offsets().inner().inner();
	if offsets.strong_count() == 1 {
		(offsets.capacity() / size_of::<i64>()).saturating_sub(1)
	} else {
		array.len()
	}
}

pub fn heap_size<T>(array: &GenericByteArray<T>) -> usize
where
	T: ByteArrayType<Offset = i64>,
{
	let values = array.values();
	let data = if values.strong_count() == 1 {
		values.capacity()
	} else {
		data_byte_len(array)
	};
	data + (capacity(array) + 1) * size_of::<i64>()
}

pub fn blob_array(values: &[Blob]) -> LargeBinaryArray {
	LargeBinaryArray::from_iter_values(values.iter().map(|blob| blob.as_bytes()))
}

pub fn utf8_get_value(array: &LargeStringArray, index: usize) -> Value {
	match get(array, index) {
		Some(s) => Value::Utf8(s.to_string()),
		None => Value::none_of(ValueType::Utf8),
	}
}

pub fn utf8_as_string(array: &LargeStringArray, index: usize) -> String {
	match get(array, index) {
		Some(s) => s.to_string(),
		None => "none".to_string(),
	}
}

pub fn blob_get_value(array: &LargeBinaryArray, index: usize) -> Value {
	match get(array, index) {
		Some(bytes) => Value::Blob(Blob::new(bytes.to_vec())),
		None => Value::none_of(ValueType::Blob),
	}
}

pub fn blob_as_string(array: &LargeBinaryArray, index: usize) -> String {
	match get(array, index) {
		Some(bytes) => Blob::new(bytes.to_vec()).to_string(),
		None => "none".to_string(),
	}
}

#[cfg(test)]
mod tests;
