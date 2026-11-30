// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		decimal::{Decimal, parse_error},
		value_type::ValueType,
	},
};

pub fn parse_decimal(fragment: Fragment) -> Result<Decimal, ValueError> {
	let fragment_owned = fragment.clone();
	let raw_value = fragment.text();

	let needs_trimming = raw_value.as_bytes().first().is_some_and(|&b| b.is_ascii_whitespace())
		|| raw_value.as_bytes().last().is_some_and(|&b| b.is_ascii_whitespace());
	let has_underscores = raw_value.as_bytes().contains(&b'_');

	let value = match (needs_trimming, has_underscores) {
		(false, false) => Cow::Borrowed(raw_value),
		(true, false) => Cow::Borrowed(raw_value.trim()),
		(false, true) => Cow::Owned(raw_value.replace('_', "")),
		(true, true) => Cow::Owned(raw_value.trim().replace('_', "")),
	};

	if value.is_empty() {
		return Err(TypeError::InvalidNumberFormat {
			target: ValueType::DECIMAL,
			fragment: fragment_owned,
		}
		.into());
	}

	Decimal::parse(&value).map_err(|error| parse_error(error, fragment_owned))
}

#[cfg(test)]
pub mod tests;
