// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn f32(&self, key: &str) -> Result<Option<f32>, ValueError> {
		self.opt_coerce(key, "a number")
	}

	pub fn require_f32(&self, key: &str) -> Result<f32, ValueError> {
		self.opt_coerce(key, "a number")?.ok_or_else(|| self.missing(key, "a number"))
	}

	pub fn f32_or(&self, key: &str, default: f32) -> Result<f32, ValueError> {
		Ok(self.opt_coerce(key, "a number")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_both_float_widths() {
		let cfg = config(vec![("f4", Value::float4(0.5f32)), ("f8", Value::float8(0.25))]);
		assert_eq!(cfg.f32("f4").unwrap(), Some(0.5));
		assert_eq!(cfg.f32("f8").unwrap(), Some(0.25), "Float8 narrows to f32");
	}

	#[test]
	fn casts_a_decimal() {
		// A fractional RQL literal arrives as a decimal, so it must read as its float, otherwise a plain
		// fraction is rejected as a wrong type.
		let cfg = config(vec![("d", Value::Decimal("0.5".parse().unwrap()))]);
		assert_eq!(cfg.f32("d").unwrap(), Some(0.5));
		assert_eq!(cfg.f32_or("d", 1.5).unwrap(), 0.5, "a present decimal must win over the default");
	}

	#[test]
	fn casts_integer_widths() {
		let cfg = config(vec![("u", Value::Uint8(4)), ("i", Value::Int2(-3)), ("big", Value::Uint16(5))]);
		assert_eq!(cfg.f32("u").unwrap(), Some(4.0));
		assert_eq!(cfg.f32("i").unwrap(), Some(-3.0));
		assert_eq!(cfg.f32("big").unwrap(), Some(5.0), "Uint16 coerces to f32");
	}

	#[test]
	fn rejects_non_numeric_values() {
		let cfg = config(vec![("s", Value::utf8("1.5")), ("b", Value::Boolean(true))]);
		assert_eq!(rejected(cfg.f32("s"), "s"), "CONV_006", "strings are not numbers");
		assert_eq!(rejected(cfg.f32("b"), "b"), "CONV_006", "booleans are not numbers");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::float4(0.5f32))]);
		assert_eq!(cfg.f32_or("present", 1.0).unwrap(), 0.5);
		assert_eq!(cfg.f32_or("absent", 0.25).unwrap(), 0.25);
		assert_eq!(cfg.require_f32("present").unwrap(), 0.5);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_f32("k"), "k"), "CONV_005");
	}
}
