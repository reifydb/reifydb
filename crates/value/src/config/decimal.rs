// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::decimal::Decimal};

impl ExtensionParams {
	pub fn decimal(&self, key: &str) -> Result<Option<Decimal>, ValueError> {
		self.opt(key, "a decimal")
	}

	pub fn require_decimal(&self, key: &str) -> Result<Decimal, ValueError> {
		self.opt(key, "a decimal")?.ok_or_else(|| self.missing(key, "a decimal"))
	}

	pub fn decimal_or(&self, key: &str, default: Decimal) -> Result<Decimal, ValueError> {
		Ok(self.opt(key, "a decimal")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::{Value, decimal::Decimal};

	#[test]
	fn casts_decimal_values() {
		let d = Decimal::from_i64(50);
		let cfg = config(vec![("d", Value::Decimal(d.clone()))]);
		assert_eq!(cfg.decimal("d").unwrap(), Some(d));
	}

	#[test]
	fn fixed_width_number_does_not_satisfy_decimal() {
		let cfg = config(vec![("f", Value::float8(50.0)), ("i", Value::Int8(50))]);
		assert_eq!(rejected(cfg.decimal("f"), "f"), "CONV_006", "a float is a distinct variant from a decimal");
		assert_eq!(rejected(cfg.decimal("i"), "i"), "CONV_006", "a fixed-width integer is not a decimal");
	}

	#[test]
	fn or_and_require_behavior() {
		let d = Decimal::from_i64(50);
		let default = Decimal::from_i64(0);
		let cfg = config(vec![("present", Value::Decimal(d.clone()))]);
		assert_eq!(cfg.decimal_or("present", default.clone()).unwrap(), d);
		assert_eq!(cfg.decimal_or("absent", default.clone()).unwrap(), default);
		assert_eq!(cfg.require_decimal("present").unwrap(), d);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_decimal("k"), "k"), "CONV_005");
	}
}
