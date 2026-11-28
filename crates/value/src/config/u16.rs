// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u16(&self, key: &str) -> Result<Option<u16>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u16(&self, key: &str) -> Result<u16, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u16_or(&self, key: &str, default: u16) -> Result<u16, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_widths_that_fit() {
		let cfg = config(vec![("a", Value::Uint2(65535)), ("b", Value::Uint8(1000)), ("c", Value::Int4(7))]);
		assert_eq!(cfg.u16("a").unwrap(), Some(65535));
		assert_eq!(cfg.u16("b").unwrap(), Some(1000));
		assert_eq!(cfg.u16("c").unwrap(), Some(7), "non-negative signed coerces to u16");
	}

	#[test]
	fn rejects_out_of_range_and_negative() {
		let cfg = config(vec![("hi", Value::Uint4(65536)), ("neg", Value::Int2(-1))]);
		assert_eq!(rejected(cfg.u16("hi"), "hi"), "CONV_007", "65536 exceeds u16::MAX");
		assert_eq!(rejected(cfg.u16("neg"), "neg"), "CONV_007", "negative does not coerce to unsigned");
	}

	#[test]
	fn rejects_non_integer() {
		let cfg = config(vec![("f", Value::float8(1.0)), ("b", Value::Boolean(false))]);
		assert_eq!(rejected(cfg.u16("f"), "f"), "CONV_006");
		assert_eq!(rejected(cfg.u16("b"), "b"), "CONV_006");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Uint2(9))]);
		assert_eq!(cfg.u16_or("present", 1).unwrap(), 9);
		assert_eq!(cfg.u16_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_u16("present").unwrap(), 9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_u16("k"), "k"), "CONV_005");
	}
}
