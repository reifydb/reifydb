// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u32(&self, key: &str) -> Result<Option<u32>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u32(&self, key: &str) -> Result<u32, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u32_or(&self, key: &str, default: u32) -> Result<u32, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_integer_widths_that_fit() {
		let cfg = config(vec![
			("a", Value::Uint1(1)),
			("b", Value::Uint4(60)),
			("c", Value::Int2(7)),
			("d", Value::Uint8(120)),
		]);
		assert_eq!(cfg.u32("a").unwrap(), Some(1));
		assert_eq!(cfg.u32("b").unwrap(), Some(60));
		assert_eq!(cfg.u32("c").unwrap(), Some(7), "non-negative signed coerces to u32");
		assert_eq!(cfg.u32("d").unwrap(), Some(120));
	}

	#[test]
	fn rejects_value_above_u32_max() {
		let cfg = config(vec![("a", Value::Uint8(u32::MAX as u64 + 1))]);
		assert_eq!(
			rejected(cfg.u32("a"), "a"),
			"CONV_007",
			"value exceeding u32::MAX is range-checked, not silently truncated"
		);
	}

	#[test]
	fn rejects_negative_and_mistyped() {
		let cfg = config(vec![("neg", Value::Int4(-3)), ("s", Value::utf8("x"))]);
		assert_eq!(rejected(cfg.u32("neg"), "neg"), "CONV_007", "negative does not coerce to unsigned");
		assert_eq!(rejected(cfg.u32("s"), "s"), "CONV_006", "string is not an integer");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Uint4(9))]);
		assert_eq!(cfg.u32_or("present", 1).unwrap(), 9);
		assert_eq!(cfg.u32_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_u32("present").unwrap(), 9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_u32("k"), "k"), "CONV_005");
	}
}
