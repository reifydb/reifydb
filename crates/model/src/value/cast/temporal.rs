// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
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
						..
					}
					| Fragment::Derived {
						..
					} = &proper_fragment
					{
						let source_text = proper_fragment.text();
						if source_text == val || source_text.contains(&format!("\"{}\"", val)) {
							let offset = val.find(&**error_text).unwrap_or(0);
							e.0.fragment =
								proper_fragment.sub_fragment(offset, error_text.len());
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
