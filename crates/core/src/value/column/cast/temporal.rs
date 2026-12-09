// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		column_view::{ColumnView, ViewData},
		value_type::ValueType,
	},
};

use crate::value::{
	cast::temporal::{text_to_date, text_to_datetime, text_to_duration, text_to_time},
	column::{builder::ColumnBuilder, push::Push},
};

pub fn to_temporal(
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if let ViewData::Utf8 {
		container,
		..
	} = &data.data
	{
		let name = data.field.name();
		match target {
			ValueType::Date => text_to_column(container, name, target, |v| text_to_date(v, &lazy_fragment)),
			ValueType::DateTime => {
				text_to_column(container, name, target, |v| text_to_datetime(v, &lazy_fragment))
			}
			ValueType::Time => text_to_column(container, name, target, |v| text_to_time(v, &lazy_fragment)),
			ValueType::Duration => {
				text_to_column(container, name, target, |v| text_to_duration(v, &lazy_fragment))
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
	} else {
		let object_type = data.get_type();
		Err(TypeError::UnsupportedCast {
			from: object_type,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into())
	}
}

pub(super) fn text_to_column<T>(
	container: &LargeStringArray,
	name: &str,
	target: ValueType,
	rule: impl Fn(&str) -> Result<T, ValueError>,
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	ColumnBuilder: Push<T>,
	T: Debug,
{
	let mut out = ColumnBuilder::with_capacity(target, container.len());
	for idx in 0..container.len() {
		if container.is_valid(idx) {
			out.push::<T>(rule(container.value(idx))?);
		} else {
			out.push_none();
		}
	}
	Ok(out.finish(name))
}
