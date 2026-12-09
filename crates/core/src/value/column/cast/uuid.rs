// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, FixedSizeBinaryArray, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		column_view::{ColumnView, ViewData},
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	},
};

use super::temporal::text_to_column;
use crate::value::cast::uuid::{retags, text_to_identity_id, text_to_uuid4, text_to_uuid7};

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
