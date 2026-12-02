// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::Duration,
};

pub(crate) fn parse_human_duration(fragment: Fragment) -> Result<Duration, ValueError> {
	let input = fragment.text();
	let bytes = input.as_bytes();
	let len = bytes.len();

	if len == 0 {
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidDurationFormat,
			message: "invalid duration format".into(),
			fragment,
		}
		.into());
	}

	let mut months = 0i32;
	let mut days = 0i32;
	let mut nanos = 0i64;
	let mut pos = 0;
	let mut found_any = false;

	let mut last_order = 0u8;

	while pos < len {
		let num_start = pos;
		while pos < len && bytes[pos].is_ascii_digit() {
			pos += 1;
		}

		if pos == num_start || pos >= len {
			return Err(TypeError::Temporal {
				kind: TemporalKind::InvalidDurationFormat,
				message: "invalid duration format".into(),
				fragment,
			}
			.into());
		}

		let num_str = &input[num_start..pos];
		let value: i64 = num_str.parse().map_err(|_| {
			let frag = fragment.sub_fragment(num_start, num_str.len());
			ValueError::from(TypeError::Temporal {
				kind: TemporalKind::InvalidDurationFormat,
				message: "invalid duration format".into(),
				fragment: frag,
			})
		})?;

		let (order, advance) = if pos + 1 < len && bytes[pos] == b'n' && bytes[pos + 1] == b's' {
			nanos += value;
			(9u8, 2)
		} else if pos + 1 < len && bytes[pos] == b'u' && bytes[pos + 1] == b's' {
			nanos += value * 1_000;
			(8u8, 2)
		} else if pos + 1 < len && bytes[pos] == b'm' && bytes[pos + 1] == b's' {
			nanos += value * 1_000_000;
			(7u8, 2)
		} else if pos + 1 < len && bytes[pos] == b'm' && bytes[pos + 1] == b'o' {
			months += value as i32;
			(2u8, 2)
		} else if bytes[pos] == b'y' {
			months += value as i32 * 12;
			(1u8, 1)
		} else if bytes[pos] == b'd' {
			days += value as i32;
			(3u8, 1)
		} else if bytes[pos] == b'h' {
			nanos += value * 60 * 60 * 1_000_000_000;
			(4u8, 1)
		} else if bytes[pos] == b'm' {
			nanos += value * 60 * 1_000_000_000;
			(5u8, 1)
		} else if bytes[pos] == b's' {
			nanos += value * 1_000_000_000;
			(6u8, 1)
		} else {
			let char_frag = fragment.sub_fragment(pos, 1);
			return Err(TypeError::Temporal {
				kind: TemporalKind::InvalidDurationCharacter,
				message: format!("invalid character in duration '{}'", char_frag.text()),
				fragment: char_frag,
			}
			.into());
		};

		if order <= last_order {
			let frag = fragment.sub_fragment(pos, advance);
			return Err(TypeError::Temporal {
				kind: TemporalKind::OutOfOrderDurationComponent {
					component: bytes[pos] as char,
				},
				message: format!("duration component '{}' is out of order", &input[pos..pos + advance]),
				fragment: frag,
			}
			.into());
		}

		last_order = order;
		pos += advance;
		found_any = true;
	}

	if !found_any {
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidDurationFormat,
			message: "invalid duration format".into(),
			fragment,
		}
		.into());
	}

	Ok(Duration::new(months, days, nanos)?)
}
