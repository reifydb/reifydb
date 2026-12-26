// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::Time,
};

pub fn parse_time(fragment: Fragment) -> Result<Time, ValueError> {
	let fragment_value = fragment.text();
	let mut time_str = fragment_value;

	if time_str.ends_with('z') {
		let parts: Vec<&str> = time_str.split(':').collect();
		if parts.len() == 3 {
			let hours_len = parts[0].len();
			let minutes_len = parts[1].len();
			let offset = hours_len + 1 + minutes_len + 1;
			let second_len = parts[2].len();
			let sub_frag = fragment.sub_fragment(offset, second_len);
			return Err(TypeError::Temporal {
				kind: TemporalKind::InvalidSecond,
				message: format!("invalid second value '{}'", sub_frag.text()),
				fragment: sub_frag,
			}
			.into());
		}
	}

	if time_str.ends_with('Z') {
		time_str = &time_str[..time_str.len() - 1];
	}

	let time_fragment_parts: Vec<&str> = time_str.split(':').collect();

	if time_fragment_parts.len() != 3 {
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidTimeFormat,
			message: "invalid time format".into(),
			fragment,
		}
		.into());
	}

	let mut offset = 0;
	if time_fragment_parts[0].trim().is_empty() {
		let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[0].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::EmptyTimeComponent,
			message: "empty time component".into(),
			fragment: sub_frag,
		}
		.into());
	}
	offset += time_fragment_parts[0].len() + 1;

	if time_fragment_parts[1].trim().is_empty() {
		let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[1].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::EmptyTimeComponent,
			message: "empty time component".into(),
			fragment: sub_frag,
		}
		.into());
	}
	offset += time_fragment_parts[1].len() + 1;

	if time_fragment_parts[2].trim().is_empty() {
		let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[2].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::EmptyTimeComponent,
			message: "empty time component".into(),
			fragment: sub_frag,
		}
		.into());
	}

	offset = 0;

	if time_fragment_parts[0].len() != 2 {
		let frag = fragment.sub_fragment(offset, time_fragment_parts[0].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidTimeComponentFormat {
				component: "hour".to_string(),
			},
			message: format!("invalid {} format '{}'", "hour", frag.text()),
			fragment: frag,
		}
		.into());
	}
	offset += time_fragment_parts[0].len() + 1;

	if time_fragment_parts[1].len() != 2 {
		let frag = fragment.sub_fragment(offset, time_fragment_parts[1].len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidTimeComponentFormat {
				component: "minute".to_string(),
			},
			message: format!("invalid {} format '{}'", "minute", frag.text()),
			fragment: frag,
		}
		.into());
	}
	offset += time_fragment_parts[1].len() + 1;

	let second_base = time_fragment_parts[2].split('.').next().unwrap();
	if second_base.len() != 2 {
		let frag = fragment.sub_fragment(offset, second_base.len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidTimeComponentFormat {
				component: "second".to_string(),
			},
			message: format!("invalid {} format '{}'", "second", frag.text()),
			fragment: frag,
		}
		.into());
	}

	offset = 0;
	let hour = time_fragment_parts[0].trim().parse::<u32>().map_err(|_| {
		let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[0].len());
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidHour,
			message: format!("invalid hour value '{}'", sub_frag.text()),
			fragment: sub_frag,
		})
	})?;
	offset += time_fragment_parts[0].len() + 1;

	let minute = time_fragment_parts[1].trim().parse::<u32>().map_err(|_| {
		let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[1].len());
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidMinute,
			message: format!("invalid minute value '{}'", sub_frag.text()),
			fragment: sub_frag,
		})
	})?;
	offset += time_fragment_parts[1].len() + 1;

	let seconds_with_fraction = time_fragment_parts[2].trim();
	let (second, nanosecond) = if seconds_with_fraction.contains('.') {
		let second_parts: Vec<&str> = seconds_with_fraction.split('.').collect();
		if second_parts.len() != 2 {
			let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[2].len());
			return Err(TypeError::Temporal {
				kind: TemporalKind::InvalidFractionalSeconds,
				message: format!("invalid fractional seconds value '{}'", sub_frag.text()),
				fragment: sub_frag,
			}
			.into());
		}

		let second = second_parts[0].parse::<u32>().map_err(|_| {
			let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[2].len());
			ValueError::from(TypeError::Temporal {
				kind: TemporalKind::InvalidSecond,
				message: format!("invalid second value '{}'", sub_frag.text()),
				fragment: sub_frag,
			})
		})?;
		let fraction_str = second_parts[1];

		let padded_fraction = if fraction_str.len() < 9 {
			format!("{:0<9}", fraction_str)
		} else {
			fraction_str.chars().take(9).collect()
		};

		let nanosecond = padded_fraction.parse::<u32>().map_err(|_| {
			let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[2].len());
			ValueError::from(TypeError::Temporal {
				kind: TemporalKind::InvalidFractionalSeconds,
				message: format!("invalid fractional seconds value '{}'", sub_frag.text()),
				fragment: sub_frag,
			})
		})?;
		(second, nanosecond)
	} else {
		let second = seconds_with_fraction.parse::<u32>().map_err(|_| {
			let sub_frag = fragment.sub_fragment(offset, time_fragment_parts[2].len());
			ValueError::from(TypeError::Temporal {
				kind: TemporalKind::InvalidSecond,
				message: format!("invalid second value '{}'", sub_frag.text()),
				fragment: sub_frag,
			})
		})?;
		(second, 0)
	};

	Time::new(hour, minute, second, nanosecond).ok_or_else(|| {
		ValueError::from(TypeError::Temporal {
			kind: TemporalKind::InvalidTimeValues,
			message: "invalid time values".into(),
			fragment,
		})
	})
}

#[cfg(test)]
pub mod tests;
