// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		blob::Blob,
		column_view::{ColumnView, ViewData},
		value_type::ValueType,
	},
};

use crate::value::column::builder::ColumnBuilder;

pub fn to_blob(data: &ColumnView, lazy_fragment: impl LazyFragment) -> Result<(FieldRef, ArrayRef), ValueError> {
	match &data.data {
		ViewData::Utf8 {
			container,
			..
		} => {
			let mut out = ColumnBuilder::with_capacity(ValueType::Blob, container.len());
			for idx in 0..container.len() {
				if container.is_valid(idx) {
					out.push(text_to_blob(container.value(idx)));
				} else {
					out.push_none()
				}
			}
			Ok(out.finish(data.field.name()))
		}
		_ => {
			let from = data.get_type();
			Err(TypeError::UnsupportedCast {
				from,
				to: ValueType::Blob,
				fragment: lazy_fragment.fragment(),
			}
			.into())
		}
	}
}

pub(crate) fn value_to_blob(value: &Value, lazy_fragment: &impl LazyFragment) -> Result<Value, ValueError> {
	match value {
		Value::Utf8(text) => Ok(Value::Blob(text_to_blob(text))),
		_ => Err(TypeError::UnsupportedCast {
			from: value.get_type(),
			to: ValueType::Blob,
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	}
}

pub(crate) fn text_to_blob(text: &str) -> Blob {
	Blob::from_utf8(Fragment::internal(text))
}

#[cfg(test)]
pub mod tests;
