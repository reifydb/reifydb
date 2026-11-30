// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{date::parse_date, time::parse_time};
use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::DateTime,
};

pub fn parse_datetime(fragment: Fragment) -> Result<DateTime, ValueError> {
	let parts: Vec<&str> = fragment.text().split('T').collect();
	if parts.len() != 2 {
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidDateTimeFormat,
			message: "invalid datetime format".into(),
			fragment,
		}
		.into());
	}

	let date_offset = 0;
	let date_fragment = fragment.sub_fragment(date_offset, parts[0].len());
	let time_offset = parts[0].len() + 1;
	let time_fragment = fragment.sub_fragment(time_offset, parts[1].len());

	let date = parse_date(date_fragment)?;
	let time = parse_time(time_fragment)?;

	DateTime::new(
		date.year(),
		date.month(),
		date.day(),
		time.hour(),
		time.minute(),
		time.second(),
		time.nanosecond(),
	)
	.ok_or_else(|| {
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::DateTimeOutOfRange,
			message: "datetime out of representable range".into(),
			fragment,
		})
	})
}

#[cfg(test)]
pub mod tests;
