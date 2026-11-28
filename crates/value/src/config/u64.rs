// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u64(&self, key: &str) -> Result<Option<u64>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u64(&self, key: &str) -> Result<u64, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u64_or(&self, key: &str, default: u64) -> Result<u64, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_every_unsigned_width() {
		let cfg = config(vec![
			("a", Value::Uint1(1)),
			("b", Value::Uint2(2)),
			("c", Value::Uint4(3)),
			("d", Value::Uint8(4)),
			("e", Value::Uint16(5)),
		]);
		assert_eq!(cfg.u64("a").unwrap(), Some(1));
		assert_eq!(cfg.u64("b").unwrap(), Some(2));
		assert_eq!(cfg.u64("c").unwrap(), Some(3));
		assert_eq!(cfg.u64("d").unwrap(), Some(4));
		assert_eq!(cfg.u64("e").unwrap(), Some(5), "Uint16 within range coerces to u64");
	}

	#[test]
	fn casts_non_negative_signed_width() {
		let cfg = config(vec![
			("a", Value::Int1(1)),
			("b", Value::Int2(2)),
			("c", Value::Int4(3)),
			("d", Value::Int8(4)),
			("e", Value::Int16(5)),
		]);
		assert_eq!(cfg.u64("a").unwrap(), Some(1));
		assert_eq!(cfg.u64("b").unwrap(), Some(2));
		assert_eq!(cfg.u64("c").unwrap(), Some(3));
		assert_eq!(cfg.u64("d").unwrap(), Some(4));
		assert_eq!(cfg.u64("e").unwrap(), Some(5), "non-negative Int16 coerces to u64");
	}

	#[test]
	fn rejects_negative_signed() {
		let cfg = config(vec![("a", Value::Int1(-1)), ("b", Value::Int4(-3)), ("c", Value::Int16(-7))]);
		assert_eq!(rejected(cfg.u64("a"), "a"), "CONV_007", "negative does not coerce to unsigned");
		assert_eq!(rejected(cfg.u64("b"), "b"), "CONV_007", "negative does not coerce to unsigned");
		assert_eq!(rejected(cfg.u64("c"), "c"), "CONV_007", "negative does not coerce to unsigned");
	}

	#[test]
	fn rejects_uint16_above_u64_max() {
		let cfg = config(vec![("a", Value::Uint16(u64::MAX as u128 + 1))]);
		assert_eq!(
			rejected(cfg.u64("a"), "a"),
			"CONV_007",
			"Uint16 above u64::MAX is range-checked and rejected"
		);
	}

	#[test]
	fn rejects_non_integer_values() {
		let cfg = config(vec![("f", Value::float8(1.0)), ("s", Value::utf8("3")), ("b", Value::Boolean(true))]);
		assert_eq!(rejected(cfg.u64("f"), "f"), "CONV_006", "floats do not coerce to u64");
		assert_eq!(rejected(cfg.u64("s"), "s"), "CONV_006", "strings are not integers");
		assert_eq!(rejected(cfg.u64("b"), "b"), "CONV_006", "booleans are not integers");
	}

	#[test]
	fn opt_and_or_handle_absent() {
		let cfg = config(vec![("present", Value::Uint4(9))]);
		assert_eq!(cfg.u64("absent").unwrap(), None);
		assert_eq!(cfg.u64_or("present", 1).unwrap(), 9);
		assert_eq!(cfg.u64_or("absent", 1).unwrap(), 1);
	}

	#[test]
	fn require_returns_value_when_present() {
		let cfg = config(vec![("window_duration", Value::Uint8(60))]);
		assert_eq!(cfg.require_u64("window_duration").unwrap(), 60);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_u64("window_duration"), "window_duration"), "CONV_005");
	}
}
