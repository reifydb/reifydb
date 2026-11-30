// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
};

pub fn parse_bool(fragment: Fragment) -> Result<bool, ValueError> {
	let value = fragment.text().trim();

	if value.is_empty() {
		return Err(TypeError::EmptyBooleanValue {
			fragment,
		}
		.into());
	}

	match value.as_bytes() {
		b"true" | b"TRUE" | b"True" => return Ok(true),
		b"false" | b"FALSE" | b"False" => return Ok(false),
		b"1" | b"1.0" => return Ok(true),
		b"0" | b"0.0" => return Ok(false),
		_ => {}
	}

	match value.len() {
		4 if value.eq_ignore_ascii_case("true") => Ok(true),
		5 if value.eq_ignore_ascii_case("false") => Ok(false),
		3 if value == "1.0" => Ok(true),
		3 if value == "0.0" => Ok(false),
		_ => {
			if value.as_bytes().iter().any(|&b| b.is_ascii_digit()) {
				Err(TypeError::InvalidNumberBoolean {
					fragment,
				}
				.into())
			} else {
				Err(TypeError::InvalidBooleanFormat {
					fragment,
				}
				.into())
			}
		}
	}
}

#[cfg(test)]
pub mod tests;
