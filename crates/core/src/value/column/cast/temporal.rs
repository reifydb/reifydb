// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		date::Date,
		datetime::DateTime,
		duration::Duration,
		temporal::parse::{
			date::parse_date, datetime::parse_datetime, duration::parse_duration, time::parse_time,
		},
		time::Time,
		value_type::ValueType,
	},
};

use super::error::CastError;
use crate::value::column::{builder::ColumnBuilder, push::Push};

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

pub(crate) fn value_to_temporal(
	value: &Value,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	if let Value::Utf8(text) = value {
		match target {
			ValueType::Date => return text_to_date(text, lazy_fragment).map(Value::Date),
			ValueType::DateTime => return text_to_datetime(text, lazy_fragment).map(Value::DateTime),
			ValueType::Time => return text_to_time(text, lazy_fragment).map(Value::Time),
			ValueType::Duration => return text_to_duration(text, lazy_fragment).map(Value::Duration),
			_ => {}
		}
	}
	Err(TypeError::UnsupportedCast {
		from: value.get_type(),
		to: target,
		fragment: lazy_fragment.fragment(),
	}
	.into())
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

macro_rules! impl_to_temporal {
	($fn_name:ident, $type:ty, $target_type:expr, $parse_fn:expr) => {
		pub(crate) fn $fn_name(val: &str, lazy_fragment: &impl LazyFragment) -> Result<$type, ValueError> {
			let temp_fragment = Fragment::internal(val);

			$parse_fn(temp_fragment).map_err(|mut e| {
				let proper_fragment = lazy_fragment.fragment();

				if let Fragment::Internal {
					text: error_text,
				} = &e.0.fragment
				{
					if let Fragment::Statement {
						text: source_text,
						..
					} = &proper_fragment
					{
						if &**source_text == val || source_text.contains(&format!("\"{}\"", val)) {
							let offset = val.find(&**error_text).unwrap_or(0);
							e.0.fragment = proper_fragment.sub_fragment(offset, error_text.len());
						} else {
							e.0.fragment = proper_fragment.clone();
						}
					} else {
						e.0.fragment = proper_fragment.clone();
					}
				}

				ValueError::from(CastError::InvalidTemporal {
					fragment: e.0.fragment.clone(),
					target: $target_type,
					cause: e.diagnostic(),
				})
			})
		}
	};
}

impl_to_temporal!(text_to_date, Date, ValueType::Date, parse_date);
impl_to_temporal!(text_to_datetime, DateTime, ValueType::DateTime, parse_datetime);
impl_to_temporal!(text_to_time, Time, ValueType::Time, parse_time);
impl_to_temporal!(text_to_duration, Duration, ValueType::Duration, parse_duration);
