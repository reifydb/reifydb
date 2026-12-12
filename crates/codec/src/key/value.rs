// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{
	key::{
		serializer::{KeySerializer, keycode_type_descending},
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
