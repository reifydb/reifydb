// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections;

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::{Duration, temporal::parse::duration::validate_component_order},
};

pub(crate) fn parse_iso_duration(fragment: Fragment) -> Result<Duration, ValueError> {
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

				months = current_number
					.parse::<i32>()
					.ok()
					.and_then(|years| years.checked_mul(12))
					.and_then(|years| months.checked_add(years))
					.ok_or_else(|| {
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

				let invalid_value = || {
					let start = char_index - current_number.len();
					let number_frag = fragment.sub_fragment(start, current_number.len());
					ValueError::from(TypeError::Temporal {
						kind: TemporalKind::InvalidDurationComponentValue {
							unit: 'M',
						},
						message: format!("invalid month/minute value '{}'", number_frag.text()),
						fragment: number_frag,
					})
				};
				let value = current_number.parse::<i64>().ok();
				if in_time_part {
					nanos = value
						.and_then(|minutes| minutes.checked_mul(60_000_000_000))
						.and_then(|minutes| nanos.checked_add(minutes))
						.ok_or_else(invalid_value)?;
				} else {
					months = value
						.and_then(|value| i32::try_from(value).ok())
						.and_then(|value| months.checked_add(value))
						.ok_or_else(invalid_value)?;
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

				days = current_number
					.parse::<i32>()
					.ok()
					.and_then(|weeks| weeks.checked_mul(7))
					.and_then(|weeks| days.checked_add(weeks))
					.ok_or_else(|| {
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

				days = current_number
					.parse::<i32>()
					.ok()
					.and_then(|value| days.checked_add(value))
					.ok_or_else(|| {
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

				nanos = current_number
					.parse::<i64>()
					.ok()
					.and_then(|hours| hours.checked_mul(3_600_000_000_000))
					.and_then(|hours| nanos.checked_add(hours))
					.ok_or_else(|| {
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
					nanos = current_number
						.parse::<f64>()
						.ok()
						.map(|seconds| seconds * 1_000_000_000.0)
						.filter(|seconds| *seconds < i64::MAX as f64)
						.and_then(|seconds| nanos.checked_add(seconds as i64))
						.ok_or_else(|| {
							let start = char_index - current_number.len();
							let number_frag =
								fragment.sub_fragment(start, current_number.len());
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
				} else {
					nanos = current_number
						.parse::<i64>()
						.ok()
						.and_then(|seconds| seconds.checked_mul(1_000_000_000))
						.and_then(|seconds| nanos.checked_add(seconds))
						.ok_or_else(|| {
							let start = char_index - current_number.len();
							let number_frag =
								fragment.sub_fragment(start, current_number.len());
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
				}

				current_number.clear();
				char_index += 1;
			}
			_ => {
				let char_frag = fragment.sub_fragment(char_index, c.len_utf8());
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
