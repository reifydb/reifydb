// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections;

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Duration,
		temporal::parse::duration::{human::parse_human_duration, iso::parse_iso_duration},
	},
};

mod human;
mod iso;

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

#[cfg(test)]
pub mod tests;
