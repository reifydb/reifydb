// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn str(&self, key: &str) -> Result<Option<String>, ValueError> {
		self.opt(key, "a string")
	}

	pub fn require_str(&self, key: &str) -> Result<String, ValueError> {
		self.opt(key, "a string")?.ok_or_else(|| self.missing(key, "a string"))
	}

	pub fn str_or(&self, key: &str, default: &str) -> Result<String, ValueError> {
		Ok(self.opt::<String>(key, "a string")?.unwrap_or_else(|| default.to_string()))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::Value;

	#[test]
	fn casts_utf8_values() {
		let cfg = config(vec![("s", Value::utf8("vwap"))]);
		assert_eq!(cfg.str("s").unwrap().as_deref(), Some("vwap"));
	}

	#[test]
	fn rejects_non_string_values() {
		let cfg = config(vec![("n", Value::Uint4(1)), ("f", Value::float8(1.0)), ("b", Value::Boolean(true))]);
		assert_eq!(rejected(cfg.str("n"), "n"), "CONV_006", "integers are not strings");
		assert_eq!(rejected(cfg.str("f"), "f"), "CONV_006", "floats are not strings");
		assert_eq!(rejected(cfg.str("b"), "b"), "CONV_006", "booleans are not strings");
	}

	#[test]
	fn str_or_returns_default_on_absent_and_refuses_mistyped() {
		let cfg = config(vec![("present", Value::utf8("vwap")), ("wrong", Value::Uint4(1))]);
		assert_eq!(cfg.str_or("present", "base_mint").unwrap(), "vwap");
		assert_eq!(cfg.str_or("absent", "base_mint").unwrap(), "base_mint");
		assert_eq!(
			rejected(cfg.str_or("wrong", "base_mint"), "wrong"),
			"CONV_006",
			"mistyped is refused, not defaulted"
		);
	}

	#[test]
	fn require_returns_value_when_present() {
		let cfg = config(vec![("col", Value::utf8("vwap"))]);
		assert_eq!(cfg.require_str("col").unwrap(), "vwap");
	}

	#[test]
	fn require_str_errors_on_wrong_type() {
		let cfg = config(vec![("k", Value::Uint4(1))]);
		assert_eq!(rejected(cfg.require_str("k"), "k"), "CONV_006");
	}
}
