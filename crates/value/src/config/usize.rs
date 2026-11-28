// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn usize(&self, key: &str) -> Result<Option<usize>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_usize(&self, key: &str) -> Result<usize, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn usize_or(&self, key: &str, default: usize) -> Result<usize, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_integer_widths_that_fit() {
		let cfg = config(vec![("a", Value::Uint2(2)), ("b", Value::Uint8(120)), ("c", Value::Int4(7))]);
		assert_eq!(cfg.usize("a").unwrap(), Some(2));
		assert_eq!(cfg.usize("b").unwrap(), Some(120));
		assert_eq!(cfg.usize("c").unwrap(), Some(7), "non-negative signed coerces to usize");
	}

	#[test]
	fn rejects_negative_and_mistyped() {
		let cfg = config(vec![("neg", Value::Int4(-3)), ("b", Value::Boolean(false))]);
		assert_eq!(rejected(cfg.usize("neg"), "neg"), "CONV_007", "negative does not coerce to unsigned");
		assert_eq!(rejected(cfg.usize("b"), "b"), "CONV_006", "boolean is not an integer");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Uint8(9))]);
		assert_eq!(cfg.usize_or("present", 1).unwrap(), 9);
		assert_eq!(cfg.usize_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_usize("present").unwrap(), 9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_usize("k"), "k"), "CONV_005");
	}
}
