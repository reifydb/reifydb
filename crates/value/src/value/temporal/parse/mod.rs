// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod date;
pub mod datetime;
pub mod duration;
pub mod time;

use date::parse_date;
use datetime::parse_datetime;
use duration::parse_duration;
use time::parse_time;

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::Value,
};

pub fn parse_temporal(fragment: Fragment) -> Result<Value, ValueError> {
	let value = fragment.text();

	if value.starts_with('P') || value.starts_with('p') {
		Ok(Value::Duration(parse_duration(fragment.clone())?))
	} else if value.contains(':') && value.contains('-') {
		Ok(Value::DateTime(parse_datetime(fragment.clone())?))
	} else if value.contains('-') {
		Ok(Value::Date(parse_date(fragment.clone())?))
	} else if value.contains(':') {
		Ok(Value::Time(parse_time(fragment.clone())?))
	} else {
		Err(TypeError::Temporal {
			kind: TemporalKind::UnrecognizedTemporalPattern,
			message: format!("Unrecognized temporal pattern: '{}'", fragment.text()),
			fragment,
		}
		.into())
	}
}
