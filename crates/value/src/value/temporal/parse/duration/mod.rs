// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections;

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::Duration,
};

fn validate_component_order(
	component: char,
	seen: &mut collections::HashSet<char>,
	last_order: &mut u8,
	current_order: u8,
	fragment: Fragment,
	char_index: usize,
) -> Result<(), ValueError> {
	let key = if component == 'M' {
		'M'
	} else {
		component
	};

	if seen.contains(&key) {
		let frag = fragment.sub_fragment(char_index, 1);
		return Err(TypeError::Temporal {
			kind: TemporalKind::DuplicateDurationComponent {
				component,
			},
			message: format!("duplicate duration component '{}'", component),
			fragment: frag,
		}
		.into());
	}

	if current_order <= *last_order {
		let frag = fragment.sub_fragment(char_index, 1);
		return Err(TypeError::Temporal {
			kind: TemporalKind::OutOfOrderDurationComponent {
				component,
			},
			message: format!("duration component '{}' is out of order", component),
			fragment: frag,
		}
		.into());
	}

	seen.insert(key);
	*last_order = current_order;
	Ok(())
}

pub fn parse_duration(fragment: Fragment) -> Result<Duration, ValueError> {
	let fragment_value = fragment.text();

	if fragment_value.starts_with('P') {
		return parse_iso_duration(fragment);
	}

	parse_human_duration(fragment)
}

fn parse_human_duration(fragment: Fragment) -> Result<Duration, ValueError> {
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

fn parse_iso_duration(fragment: Fragment) -> Result<Duration, ValueError> {
	let fragment_value = fragment.text();

	if fragment_value.len() == 1 || fragment_value == "PT" {
		return Err(TypeError::Temporal {
			kind: TemporalKind::InvalidDurationFormat,
			message: "invalid duration format".into(),
			fragment,
		}
		.into());
	}

	let chars = fragment_value.chars().skip(1);
	let mut months = 0i32;
	let mut days = 0i32;
	let mut nanos = 0i64;
	let mut current_number = String::new();
	let mut in_time_part = false;
	let mut char_index = 1;

	let mut seen_date_components = collections::HashSet::new();
	let mut seen_time_components = collections::HashSet::new();
	let mut last_date_component_order = 0u8;
	let mut last_time_component_order = 0u8;

	for c in chars {
		match c {
			'T' => {
				in_time_part = true;
				char_index += 1;
			}
			'0'..='9' | '.' => {
				current_number.push(c);
				char_index += 1;
			}
			'Y' => {
				if in_time_part {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidUnitInContext {
							unit: 'Y',
							in_time_part: true,
						},
						message: format!("invalid unit '{}' in {}", 'Y', "time part (after T)"),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.is_empty() {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::IncompleteDurationSpecification,
						message: "incomplete duration specification".into(),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.contains('.') {
					let start = char_index - current_number.len();
					let dot_pos = start + current_number.find('.').unwrap();
					let char_frag = fragment.sub_fragment(dot_pos, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationCharacter,
						message: format!(
							"invalid character in duration '{}'",
							char_frag.text()
						),
						fragment: char_frag,
					}
					.into());
				}

				validate_component_order(
					'Y',
					&mut seen_date_components,
					&mut last_date_component_order,
					1,
					fragment.clone(),
					char_index,
				)?;

				let years: i32 = current_number.parse().map_err(|_| {
					let start = char_index - current_number.len();
					let number_frag = fragment.sub_fragment(start, current_number.len());
					ValueError::from(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationComponentValue {
							unit: 'Y',
						},
						message: format!("invalid year value '{}'", number_frag.text()),
						fragment: number_frag,
					})
				})?;
				months += years * 12;
				current_number.clear();
				char_index += 1;
			}
			'M' => {
				if current_number.is_empty() {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::IncompleteDurationSpecification,
						message: "incomplete duration specification".into(),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.contains('.') {
					let start = char_index - current_number.len();
					let dot_pos = start + current_number.find('.').unwrap();
					let char_frag = fragment.sub_fragment(dot_pos, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationCharacter,
						message: format!(
							"invalid character in duration '{}'",
							char_frag.text()
						),
						fragment: char_frag,
					}
					.into());
				}

				if in_time_part {
					validate_component_order(
						'M',
						&mut seen_time_components,
						&mut last_time_component_order,
						2,
						fragment.clone(),
						char_index,
					)?;
				} else {
					validate_component_order(
						'M',
						&mut seen_date_components,
						&mut last_date_component_order,
						2,
						fragment.clone(),
						char_index,
					)?;
				}

				let value: i64 = current_number.parse().map_err(|_| {
					let start = char_index - current_number.len();
					let number_frag = fragment.sub_fragment(start, current_number.len());
					ValueError::from(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationComponentValue {
							unit: 'M',
						},
						message: format!("invalid month/minute value '{}'", number_frag.text()),
						fragment: number_frag,
					})
				})?;
				if in_time_part {
					nanos += value * 60 * 1_000_000_000;
				} else {
					months += value as i32;
				}
				current_number.clear();
				char_index += 1;
			}
			'W' => {
				if in_time_part {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidUnitInContext {
							unit: 'W',
							in_time_part: true,
						},
						message: format!("invalid unit '{}' in {}", 'W', "time part (after T)"),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.is_empty() {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::IncompleteDurationSpecification,
						message: "incomplete duration specification".into(),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.contains('.') {
					let start = char_index - current_number.len();
					let dot_pos = start + current_number.find('.').unwrap();
					let char_frag = fragment.sub_fragment(dot_pos, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationCharacter,
						message: format!(
							"invalid character in duration '{}'",
							char_frag.text()
						),
						fragment: char_frag,
					}
					.into());
				}

				validate_component_order(
					'W',
					&mut seen_date_components,
					&mut last_date_component_order,
					3,
					fragment.clone(),
					char_index,
				)?;

				let weeks: i32 = current_number.parse().map_err(|_| {
					let start = char_index - current_number.len();
					let number_frag = fragment.sub_fragment(start, current_number.len());
					ValueError::from(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationComponentValue {
							unit: 'W',
						},
						message: format!("invalid week value '{}'", number_frag.text()),
						fragment: number_frag,
					})
				})?;
				days += weeks * 7;
				current_number.clear();
				char_index += 1;
			}
			'D' => {
				if in_time_part {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidUnitInContext {
							unit: 'D',
							in_time_part: true,
						},
						message: format!("invalid unit '{}' in {}", 'D', "time part (after T)"),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.is_empty() {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::IncompleteDurationSpecification,
						message: "incomplete duration specification".into(),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.contains('.') {
					let start = char_index - current_number.len();
					let dot_pos = start + current_number.find('.').unwrap();
					let char_frag = fragment.sub_fragment(dot_pos, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationCharacter,
						message: format!(
							"invalid character in duration '{}'",
							char_frag.text()
						),
						fragment: char_frag,
					}
					.into());
				}

				validate_component_order(
					'D',
					&mut seen_date_components,
					&mut last_date_component_order,
					4,
					fragment.clone(),
					char_index,
				)?;

				let day_value: i32 = current_number.parse().map_err(|_| {
					let start = char_index - current_number.len();
					let number_frag = fragment.sub_fragment(start, current_number.len());
					ValueError::from(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationComponentValue {
							unit: 'D',
						},
						message: format!("invalid day value '{}'", number_frag.text()),
						fragment: number_frag,
					})
				})?;
				days += day_value;
				current_number.clear();
				char_index += 1;
			}
			'H' => {
				if !in_time_part {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidUnitInContext {
							unit: 'H',
							in_time_part: false,
						},
						message: format!(
							"invalid unit '{}' in {}",
							'H', "date part (before T)"
						),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.is_empty() {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::IncompleteDurationSpecification,
						message: "incomplete duration specification".into(),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.contains('.') {
					let start = char_index - current_number.len();
					let dot_pos = start + current_number.find('.').unwrap();
					let char_frag = fragment.sub_fragment(dot_pos, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationCharacter,
						message: format!(
							"invalid character in duration '{}'",
							char_frag.text()
						),
						fragment: char_frag,
					}
					.into());
				}

				validate_component_order(
					'H',
					&mut seen_time_components,
					&mut last_time_component_order,
					1,
					fragment.clone(),
					char_index,
				)?;

				let hours: i64 = current_number.parse().map_err(|_| {
					let start = char_index - current_number.len();
					let number_frag = fragment.sub_fragment(start, current_number.len());
					ValueError::from(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationComponentValue {
							unit: 'H',
						},
						message: format!("invalid hour value '{}'", number_frag.text()),
						fragment: number_frag,
					})
				})?;
				nanos += hours * 60 * 60 * 1_000_000_000;
				current_number.clear();
				char_index += 1;
			}
			'S' => {
				if !in_time_part {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::InvalidUnitInContext {
							unit: 'S',
							in_time_part: false,
						},
						message: format!(
							"invalid unit '{}' in {}",
							'S', "date part (before T)"
						),
						fragment: unit_frag,
					}
					.into());
				}
				if current_number.is_empty() {
					let unit_frag = fragment.sub_fragment(char_index, 1);
					return Err(TypeError::Temporal {
						kind: TemporalKind::IncompleteDurationSpecification,
						message: "incomplete duration specification".into(),
						fragment: unit_frag,
					}
					.into());
				}

				validate_component_order(
					'S',
					&mut seen_time_components,
					&mut last_time_component_order,
					3,
					fragment.clone(),
					char_index,
				)?;

				if current_number.contains('.') {
					let seconds_float: f64 = current_number.parse().map_err(|_| {
						let start = char_index - current_number.len();
						let number_frag = fragment.sub_fragment(start, current_number.len());
						ValueError::from(TypeError::Temporal {
							kind: TemporalKind::InvalidDurationComponentValue {
								unit: 'S',
							},
							message: format!(
								"invalid second value '{}'",
								number_frag.text()
							),
							fragment: number_frag,
						})
					})?;
					nanos += (seconds_float * 1_000_000_000.0) as i64;
				} else {
					let seconds: i64 = current_number.parse().map_err(|_| {
						let start = char_index - current_number.len();
						let number_frag = fragment.sub_fragment(start, current_number.len());
						ValueError::from(TypeError::Temporal {
							kind: TemporalKind::InvalidDurationComponentValue {
								unit: 'S',
							},
							message: format!(
								"invalid second value '{}'",
								number_frag.text()
							),
							fragment: number_frag,
						})
					})?;
					nanos += seconds * 1_000_000_000;
				}

				current_number.clear();
				char_index += 1;
			}
			_ => {
				let char_frag = fragment.sub_fragment(char_index, 1);
				return Err(TypeError::Temporal {
					kind: TemporalKind::InvalidDurationCharacter,
					message: format!("invalid character in duration '{}'", char_frag.text()),
					fragment: char_frag,
				}
				.into());
			}
		}
	}

	if !current_number.is_empty() {
		let start = char_index - current_number.len();
		let number_frag = fragment.sub_fragment(start, current_number.len());
		return Err(TypeError::Temporal {
			kind: TemporalKind::IncompleteDurationSpecification,
			message: "incomplete duration specification".into(),
			fragment: number_frag,
		}
		.into());
	}

	Ok(Duration::new(months, days, nanos)?)
}

#[cfg(test)]
pub mod tests;
