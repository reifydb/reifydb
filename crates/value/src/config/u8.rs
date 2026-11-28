// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u8(&self, key: &str) -> Result<Option<u8>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u8(&self, key: &str) -> Result<u8, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u8_or(&self, key: &str, default: u8) -> Result<u8, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_widths_that_fit() {
		let cfg = config(vec![("a", Value::Uint1(255)), ("b", Value::Uint8(200)), ("c", Value::Int4(5))]);
		assert_eq!(cfg.u8("a").unwrap(), Some(255));
		assert_eq!(cfg.u8("b").unwrap(), Some(200), "wider unsigned within u8 range coerces down");
		assert_eq!(cfg.u8("c").unwrap(), Some(5), "non-negative signed coerces to u8");
	}

	#[test]
	fn rejects_out_of_range_and_negative() {
		let cfg = config(vec![("hi", Value::Uint2(256)), ("neg", Value::Int1(-1))]);
		assert_eq!(rejected(cfg.u8("hi"), "hi"), "CONV_007", "256 exceeds u8::MAX");
		assert_eq!(rejected(cfg.u8("neg"), "neg"), "CONV_007", "negative does not coerce to unsigned");
	}

	#[test]
	fn rejects_non_integer() {
		let cfg = config(vec![("f", Value::float8(1.0)), ("s", Value::utf8("1"))]);
		assert_eq!(rejected(cfg.u8("f"), "f"), "CONV_006");
		assert_eq!(rejected(cfg.u8("s"), "s"), "CONV_006");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Uint1(9))]);
		assert_eq!(cfg.u8_or("present", 1).unwrap(), 9);
		assert_eq!(cfg.u8_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_u8("present").unwrap(), 9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_u8("k"), "k"), "CONV_005");
	}
}
