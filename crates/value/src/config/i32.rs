// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn i32(&self, key: &str) -> Result<Option<i32>, ValueError> {
		self.opt_coerce(key, "an integer")
	}

	pub fn require_i32(&self, key: &str) -> Result<i32, ValueError> {
		self.opt_coerce(key, "an integer")?.ok_or_else(|| self.missing(key, "an integer"))
	}

	pub fn i32_or(&self, key: &str, default: i32) -> Result<i32, ValueError> {
		Ok(self.opt_coerce(key, "an integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_widths_that_fit() {
		let cfg =
			config(vec![("a", Value::Int2(-1000)), ("b", Value::Int8(2147483647)), ("c", Value::Uint4(5))]);
		assert_eq!(cfg.i32("a").unwrap(), Some(-1000));
		assert_eq!(cfg.i32("b").unwrap(), Some(2147483647));
		assert_eq!(cfg.i32("c").unwrap(), Some(5), "unsigned within range coerces to i32");
	}

	#[test]
	fn rejects_out_of_range() {
		let cfg = config(vec![("hi", Value::Int8(2147483648)), ("u", Value::Uint8(u32::MAX as u64))]);
		assert_eq!(rejected(cfg.i32("hi"), "hi"), "CONV_007", "2147483648 exceeds i32::MAX");
		assert_eq!(rejected(cfg.i32("u"), "u"), "CONV_007", "u32::MAX exceeds i32::MAX");
	}

	#[test]
	fn rejects_non_integer() {
		let cfg = config(vec![("f", Value::float8(1.0)), ("s", Value::utf8("1"))]);
		assert_eq!(rejected(cfg.i32("f"), "f"), "CONV_006");
		assert_eq!(rejected(cfg.i32("s"), "s"), "CONV_006");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Int4(-9))]);
		assert_eq!(cfg.i32_or("present", 1).unwrap(), -9);
		assert_eq!(cfg.i32_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_i32("present").unwrap(), -9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_i32("k"), "k"), "CONV_005");
	}
}
