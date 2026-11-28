// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn i64(&self, key: &str) -> Result<Option<i64>, ValueError> {
		self.opt_coerce(key, "an integer")
	}

	pub fn require_i64(&self, key: &str) -> Result<i64, ValueError> {
		self.opt_coerce(key, "an integer")?.ok_or_else(|| self.missing(key, "an integer"))
	}

	pub fn i64_or(&self, key: &str, default: i64) -> Result<i64, ValueError> {
		Ok(self.opt_coerce(key, "an integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_every_signed_width() {
		let cfg = config(vec![
			("a", Value::Int1(-1)),
			("b", Value::Int2(-2)),
			("c", Value::Int4(-3)),
			("d", Value::Int8(-4)),
			("e", Value::Int16(-5)),
		]);
		assert_eq!(cfg.i64("a").unwrap(), Some(-1));
		assert_eq!(cfg.i64("b").unwrap(), Some(-2));
		assert_eq!(cfg.i64("c").unwrap(), Some(-3));
		assert_eq!(cfg.i64("d").unwrap(), Some(-4));
		assert_eq!(cfg.i64("e").unwrap(), Some(-5), "negative Int16 within range coerces to i64");
	}

	#[test]
	fn casts_unsigned_widths_within_range() {
		let cfg = config(vec![
			("a", Value::Uint1(1)),
			("b", Value::Uint2(2)),
			("c", Value::Uint4(3)),
			("d", Value::Uint8(4)),
			("e", Value::Uint16(5)),
		]);
		assert_eq!(cfg.i64("a").unwrap(), Some(1));
		assert_eq!(cfg.i64("b").unwrap(), Some(2));
		assert_eq!(cfg.i64("c").unwrap(), Some(3));
		assert_eq!(cfg.i64("d").unwrap(), Some(4));
		assert_eq!(cfg.i64("e").unwrap(), Some(5), "unsigned that fits coerces to i64");
	}

	#[test]
	fn rejects_unsigned_above_i64_max() {
		let cfg = config(vec![("u8", Value::Uint8(u64::MAX)), ("u16", Value::Uint16(i64::MAX as u128 + 1))]);
		assert_eq!(
			rejected(cfg.i64("u8"), "u8"),
			"CONV_007",
			"Uint8 above i64::MAX is range-checked and rejected"
		);
		assert_eq!(
			rejected(cfg.i64("u16"), "u16"),
			"CONV_007",
			"Uint16 above i64::MAX is range-checked and rejected"
		);
	}

	#[test]
	fn rejects_non_integer_values() {
		let cfg = config(vec![("f", Value::float8(2.0)), ("s", Value::utf8("1"))]);
		assert_eq!(rejected(cfg.i64("f"), "f"), "CONV_006", "floats do not coerce to i64");
		assert_eq!(rejected(cfg.i64("s"), "s"), "CONV_006", "strings are not integers");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Int4(-9))]);
		assert_eq!(cfg.i64_or("present", 1).unwrap(), -9);
		assert_eq!(cfg.i64_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_i64("present").unwrap(), -9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_i64("k"), "k"), "CONV_005");
	}
}
