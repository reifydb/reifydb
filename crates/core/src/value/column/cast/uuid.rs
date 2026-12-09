// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, FixedSizeBinaryArray, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		identity::IdentityId,
		uuid::{
			Uuid4, Uuid7,
			parse::{parse_identity_id, parse_uuid4, parse_uuid7},
		},
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	},
};

use super::{error::CastError, temporal::text_to_column};

pub fn to_uuid(
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	match &data.data {
		ViewData::Utf8 {
			container,
			..
		} => from_text(container, data.field.name(), target, lazy_fragment),
		ViewData::Uuid4(container) => from_fixed(data, container, ValueType::Uuid4, target, lazy_fragment),
		ViewData::Uuid7(container) => from_fixed(data, container, ValueType::Uuid7, target, lazy_fragment),
		ViewData::IdentityId(container) => {
			from_fixed(data, container, ValueType::IdentityId, target, lazy_fragment)
		}
		_ => {
			let object_type = data.get_type();
			Err(TypeError::UnsupportedCast {
				from: object_type,
				to: target,
				fragment: lazy_fragment.fragment(),
			}
			.into())
		}
	}
}

#[inline]
fn from_text(
	container: &LargeStringArray,
	name: &str,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	match target {
		ValueType::Uuid4 => text_to_column(container, name, target, |v| text_to_uuid4(v, &lazy_fragment)),
		ValueType::Uuid7 => text_to_column(container, name, target, |v| text_to_uuid7(v, &lazy_fragment)),
		ValueType::IdentityId => {
			text_to_column(container, name, target, |v| text_to_identity_id(v, &lazy_fragment))
		}
		_ => {
			let object_type = ValueType::Utf8;
			Err(TypeError::UnsupportedCast {
				from: object_type,
				to: target,
				fragment: lazy_fragment.fragment(),
			}
			.into())
		}
	}
}

pub(crate) fn value_to_uuid(
	value: &Value,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	let from = value.get_type();
	match value {
		Value::Utf8(text) => match target {
			ValueType::Uuid4 => return text_to_uuid4(text, lazy_fragment).map(Value::Uuid4),
			ValueType::Uuid7 => return text_to_uuid7(text, lazy_fragment).map(Value::Uuid7),
			ValueType::IdentityId => return text_to_identity_id(text, lazy_fragment).map(Value::IdentityId),
			_ => {}
		},
		Value::Uuid4(_) | Value::Uuid7(_) | Value::IdentityId(_) if retags(&from, &target) => {
			return Ok(match (value, &target) {
				(Value::Uuid7(v), ValueType::IdentityId) => Value::IdentityId(IdentityId::from(*v)),
				(Value::IdentityId(v), ValueType::Uuid7) => Value::Uuid7(Uuid7::from(*v)),
				_ => value.clone(),
			});
		}
		_ => {}
	}
	Err(TypeError::UnsupportedCast {
		from,
		to: target,
		fragment: lazy_fragment.fragment(),
	}
	.into())
}

macro_rules! impl_to_uuid {
	($fn_name:ident, $type:ty, $target_type:expr, $parse_fn:expr) => {
		pub(crate) fn $fn_name(val: &str, lazy_fragment: &impl LazyFragment) -> Result<$type, ValueError> {
			let temp_fragment = Fragment::internal(val);

			$parse_fn(temp_fragment).map_err(|mut e| {
				let proper_fragment = lazy_fragment.fragment();

				e.0.with_fragment(proper_fragment.clone());

				ValueError::from(CastError::InvalidUuid {
					fragment: proper_fragment,
					target: $target_type,
					cause: *e.0,
				})
			})
		}
	};
}

impl_to_uuid!(text_to_uuid4, Uuid4, ValueType::Uuid4, parse_uuid4);
impl_to_uuid!(text_to_uuid7, Uuid7, ValueType::Uuid7, parse_uuid7);
impl_to_uuid!(text_to_identity_id, IdentityId, ValueType::IdentityId, parse_identity_id);

pub(crate) fn retags(from: &ValueType, to: &ValueType) -> bool {
	matches!(
		(from, to),
		(ValueType::Uuid4, ValueType::Uuid4)
			| (ValueType::Uuid7, ValueType::Uuid7 | ValueType::IdentityId)
			| (ValueType::IdentityId, ValueType::IdentityId | ValueType::Uuid7)
	)
}

#[inline]
fn from_fixed(
	data: &ColumnView,
	container: &FixedSizeBinaryArray,
	from: ValueType,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	match retags(&from, &target) {
		true => Ok(retag(data, container, target)),
		false => Err(TypeError::UnsupportedCast {
			from,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	}
}

fn retag(data: &ColumnView, container: &FixedSizeBinaryArray, target: ValueType) -> (FieldRef, ArrayRef) {
	let value_type = match data.is_nullable() {
		true => ValueType::Option(Box::new(target)),
		false => target,
	};
	named(
		data.field.name(),
		FieldType {
			value_type: Some(value_type),
			..FieldType::default()
		},
		Arc::new(container.clone()),
	)
}
