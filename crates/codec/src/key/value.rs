// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{
	key::{
		deserializer::KeyDeserializer,
		serializer::{KeySerializer, key_error, keycode_type_descending},
		sort::SortOrder,
	},
	tag::ValueKind,
};

pub fn extend_value_with_direction(
	row: &mut KeySerializer,
	value: &Value,
	key_type: &ValueType,
	direction: SortOrder,
) -> Result<(), ValueError> {
	let start = row.len();
	let descending = match value {
		Value::None {
			..
		} => {
			row.try_extend_value(&Value::None {
				inner: key_type.clone(),
			})?;
			keycode_type_descending(key_type)
		}
		Value::Enum(variant, _) => {
			row.extend_kind(ValueKind::Enum).extend_str(&variant.variant);
			keycode_type_descending(&value.get_type())
		}
		present => {
			row.try_extend_value(present)?;
			keycode_type_descending(&present.get_type())
		}
	};
	if matches!(direction, SortOrder::Asc) == descending {
		row.complement_from(start);
	}
	Ok(())
}

pub fn read_value_with_direction(
	input: &mut &[u8],
	key_type: &ValueType,
	direction: SortOrder,
) -> Result<Value, ValueError> {
	if !keycode_type_descending(key_type) {
		return Err(key_error(format!(
			"a key of type {key_type} cannot be read back: none and present values disagree on the complement"
		)));
	}
	let raw: Cow<'_, [u8]> = match direction {
		SortOrder::Asc => Cow::Owned(input.iter().map(|byte| !byte).collect()),
		SortOrder::Desc => Cow::Borrowed(*input),
	};
	let mut deserializer = KeyDeserializer::from_bytes(&raw);
	let value = deserializer.read_value(key_type, false)?;
	let (consumed, rest) = input.split_at(input.len() - deserializer.remaining());
	let mut canonical = KeySerializer::with_capacity(consumed.len());
	extend_value_with_direction(&mut canonical, &value, key_type, direction)?;
	if canonical.finish().as_slice() != consumed {
		return Err(key_error(format!(
			"non-canonical key bytes for a value of type {key_type}: {value:?} is never written this way"
		)));
	}
	*input = rest;
	Ok(value)
}
