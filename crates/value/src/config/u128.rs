// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u128(&self, key: &str) -> Result<Option<u128>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u128(&self, key: &str) -> Result<u128, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u128_or(&self, key: &str, default: u128) -> Result<u128, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_every_unsigned_width() {
		let cfg = config(vec![("a", Value::Uint1(1)), ("b", Value::Uint16(u128::MAX)), ("c", Value::Int8(7))]);
		assert_eq!(cfg.u128("a").unwrap(), Some(1));
		assert_eq!(cfg.u128("b").unwrap(), Some(u128::MAX), "Uint16 round-trips through u128");
		assert_eq!(cfg.u128("c").unwrap(), Some(7), "non-negative signed coerces to u128");
	}

	#[test]
	fn rejects_negative() {
		let cfg = config(vec![("neg", Value::Int16(-1))]);
		assert_eq!(rejected(cfg.u128("neg"), "neg"), "CONV_007", "negative does not coerce to unsigned");
	}

	#[test]
	fn rejects_non_integer() {
		let cfg = config(vec![("f", Value::float8(1.0)), ("s", Value::utf8("1"))]);
		assert_eq!(rejected(cfg.u128("f"), "f"), "CONV_006");
		assert_eq!(rejected(cfg.u128("s"), "s"), "CONV_006");
	}

	#[test]
	fn or_and_require_behavior() {
		let cfg = config(vec![("present", Value::Uint16(9))]);
		assert_eq!(cfg.u128_or("present", 1).unwrap(), 9);
		assert_eq!(cfg.u128_or("absent", 1).unwrap(), 1);
		assert_eq!(cfg.require_u128("present").unwrap(), 9);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_u128("k"), "k"), "CONV_005");
	}
}
