// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		identity::IdentityId,
		uuid::{
			Uuid4, Uuid7,
			parse::{parse_identity_id, parse_uuid4, parse_uuid7},
		},
		value_type::ValueType,
	},
};

use super::error::CastError;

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
			ValueType::IdentityId => {
				return text_to_identity_id(text, lazy_fragment).map(Value::IdentityId);
			}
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
		fn $fn_name(val: &str, lazy_fragment: &impl LazyFragment) -> Result<$type, ValueError> {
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
