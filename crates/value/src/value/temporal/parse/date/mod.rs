// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::Date,
};

pub fn parse_date(fragment: Fragment) -> Result<Date, ValueError> {
	let value = fragment.text();
	let parts: Vec<&str> = value.split('-').collect();

	if parts.len() != 3 {
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidDateFormat,
			message: "invalid date format".into(),
			fragment,
		}
		.into());
	}

	let year_str = parts[0].trim();
	let month_str = parts[1].trim();
	let day_str = parts[2].trim();

	let mut offset = 0;
	if year_str.is_empty() {
		let year_frag = fragment.sub_fragment(offset, parts[0].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::EmptyDateComponent,
			message: "empty date component".into(),
			fragment: year_frag,
		}
		.into());
	}
	offset += parts[0].len() + 1;

	if month_str.is_empty() {
		let month_frag = fragment.sub_fragment(offset, parts[1].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::EmptyDateComponent,
			message: "empty date component".into(),
			fragment: month_frag,
		}
		.into());
	}
	offset += parts[1].len() + 1;

	if day_str.is_empty() {
		let day_frag = fragment.sub_fragment(offset, parts[2].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::EmptyDateComponent,
			message: "empty date component".into(),
			fragment: day_frag,
		}
		.into());
	}

	offset = 0;

	if year_str.len() != 4 {
		let year_frag = fragment.sub_fragment(offset, parts[0].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidYear,
			message: format!("invalid year value '{}'", year_frag.text()),
			fragment: year_frag,
		}
		.into());
	}

	let year = year_str.parse::<i32>().map_err(|_| {
		let year_frag = fragment.sub_fragment(offset, parts[0].len());
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidYear,
			message: format!("invalid year value '{}'", year_frag.text()),
			fragment: year_frag,
		})
	})?;
	offset += parts[0].len() + 1;

	if month_str.len() != 2 {
		let month_frag = fragment.sub_fragment(offset, parts[1].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidMonth,
			message: format!("invalid month value '{}'", month_frag.text()),
			fragment: month_frag,
		}
		.into());
	}

	let month = month_str.parse::<u32>().map_err(|_| {
		let month_frag = fragment.sub_fragment(offset, parts[1].len());
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidMonth,
			message: format!("invalid month value '{}'", month_frag.text()),
			fragment: month_frag,
		})
	})?;
	offset += parts[1].len() + 1;

	if day_str.len() != 2 {
		let day_frag = fragment.sub_fragment(offset, parts[2].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidDay,
			message: format!("invalid day value '{}'", day_frag.text()),
			fragment: day_frag,
		}
		.into());
	}

	let day = day_str.parse::<u32>().map_err(|_| {
		let day_frag = fragment.sub_fragment(offset, parts[2].len());
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidDay,
			message: format!("invalid day value '{}'", day_frag.text()),
			fragment: day_frag,
		})
	})?;

	Date::new(year, month, day).ok_or_else(|| {
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidDateValues,
			message: "invalid date values".into(),
			fragment,
		})
	})
}

#[cfg(test)]
pub mod tests;
