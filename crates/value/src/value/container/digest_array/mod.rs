// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Borrow;

use arrow_array::{Array, LargeBinaryArray, builder::LargeBinaryBuilder};

use crate::value::{Value, container::varlen_array, digest::Digest};

fn decode(row: &[u8]) -> Digest {
	Digest::decode(row).unwrap_or_else(|error| panic!("corrupt Digest row {row:02x?}: {error}"))
}

pub fn digest_array<B: Borrow<Digest>>(values: impl IntoIterator<Item = Option<B>>) -> LargeBinaryArray {
	let mut builder = LargeBinaryBuilder::new();
	for value in values {
		match value {
			Some(digest) => push_digest(&mut builder, digest.borrow()),
			None => builder.append_null(),
		}
	}
	builder.finish()
}

pub fn push_digest(builder: &mut LargeBinaryBuilder, digest: &Digest) {
	builder.append_value(digest.encode());
}

pub fn get(array: &LargeBinaryArray, index: usize) -> Option<Digest> {
	varlen_array::get(array, index).filter(|_| array.is_valid(index)).map(decode)
}

pub fn iter(array: &LargeBinaryArray) -> impl Iterator<Item = Option<Digest>> + '_ {
	(0..array.len()).map(move |index| get(array, index))
}

pub fn is_defined(array: &LargeBinaryArray, index: usize) -> bool {
	index < array.len() && array.is_valid(index)
}

pub fn get_value(array: &LargeBinaryArray, index: usize) -> Value {
	match get(array, index) {
		Some(digest) => Value::Digest(Box::new(digest)),
		None => Value::none(),
	}
}

pub fn as_string(array: &LargeBinaryArray, index: usize) -> String {
	get_value(array, index).to_string()
}

#[cfg(test)]
mod tests;
