// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Borrow;

use arrow_array::{
	Array, LargeBinaryArray,
	builder::{ArrayBuilder, LargeBinaryBuilder},
};
use postcard::{from_bytes, to_allocvec};

use crate::{
	error::ValueError,
	util::{bitmap, kernel},
	value::{Value, container::varlen_array, value_type::ValueType},
};

fn encode(value: &Value, row: usize) -> Vec<u8> {
	if let Value::None {
		..
	} = value
	{
		panic!("an Any cell can not hold a none, row {row} must be a null row");
	}
	to_allocvec(value).expect("postcard serialization of a Value is total")
}

fn decode(row: &[u8]) -> Value {
	if row.is_empty() {
		panic!("empty Any row");
	}
	match from_bytes(row) {
		Ok(Value::None {
			..
		}) => panic!("corrupt Any row {row:02x?}: an encoded none, a none is a null row"),
		Ok(value) => value,
		Err(error) => panic!("corrupt Any row {row:02x?}: {error}"),
	}
}

pub fn any_array<B: Borrow<Value>>(values: impl IntoIterator<Item = B>) -> LargeBinaryArray {
	let mut builder = LargeBinaryBuilder::new();
	for (row, value) in values.into_iter().enumerate() {
		builder.append_value(encode(value.borrow(), row));
	}
	builder.finish()
}

pub fn any_array_optional<B: Borrow<Value>>(values: impl IntoIterator<Item = Option<B>>) -> LargeBinaryArray {
	let mut builder = LargeBinaryBuilder::new();
	for (row, value) in values.into_iter().enumerate() {
		match value {
			Some(value) => builder.append_value(encode(value.borrow(), row)),
			None => builder.append_null(),
		}
	}
	builder.finish()
}

pub fn push_any(builder: &mut LargeBinaryBuilder, value: &Value) {
	let row = builder.len();
	builder.append_value(encode(value, row));
}

pub fn get(array: &LargeBinaryArray, index: usize) -> Option<Value> {
	varlen_array::get(array, index).filter(|_| array.is_valid(index)).map(decode)
}

pub fn values(array: &LargeBinaryArray) -> Vec<Value> {
	(0..array.len()).map(|index| get(array, index).unwrap_or_else(Value::none)).collect()
}

pub fn get_value(array: &LargeBinaryArray, declared_type: Option<&ValueType>, index: usize) -> Value {
	match (get(array, index), declared_type) {
		(Some(value), Some(ValueType::List(_)) | Some(ValueType::Record(_))) => value,
		(Some(value), _) => Value::Any(Box::new(value)),
		(None, _) => Value::none(),
	}
}

pub fn as_string(array: &LargeBinaryArray, index: usize) -> String {
	match get(array, index) {
		Some(value) => format!("{}", value),
		None => "none".to_string(),
	}
}

pub fn reorder(array: &LargeBinaryArray, indices: &[usize]) -> Result<LargeBinaryArray, ValueError> {
	kernel::rows_in_range(indices, array.len())?;
	let mut builder = LargeBinaryBuilder::with_capacity(indices.len(), varlen_array::compact_parts(array).0.len());
	for &index in indices {
		builder.append_value(array.value(index));
	}
	Ok(varlen_array::attach_nulls(builder.finish(), bitmap::reorder_nulls(array.logical_nulls().as_ref(), indices)))
}

pub fn equals(left: &LargeBinaryArray, right: &LargeBinaryArray) -> bool {
	left.len() == right.len() && (0..left.len()).all(|index| get(left, index) == get(right, index))
}

#[cfg(test)]
mod tests;
