// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::value_type::ValueType;

impl ValueType {
	pub fn super_type_of<I>(iter: I) -> ValueType
	where
		I: IntoIterator<Item = ValueType>,
	{
		let mut iter = iter.into_iter();
		match iter.next() {
			Some(first) => iter.fold(first, ValueType::promote),
			None => ValueType::Any,
		}
	}

	pub fn list_element_of<I>(iter: I) -> ValueType
	where
		I: IntoIterator<Item = ValueType>,
	{
		let mut types: Vec<ValueType> = Vec::new();
		for item in iter {
			if !types.contains(&item) {
				types.push(item);
			}
		}
		match types.as_slice() {
			[] => ValueType::Any,
			[single] => single.clone(),
			mixed if mixed.iter().all(ValueType::is_number) => {
				ValueType::super_type_of(mixed.iter().cloned())
			}
			_ => ValueType::Any,
		}
	}
}

#[cfg(test)]
mod tests;
