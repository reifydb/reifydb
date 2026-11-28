// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::datetime::DateTime};

impl ExtensionParams {
	pub fn datetime(&self, key: &str) -> Result<Option<DateTime>, ValueError> {
		self.opt_coerce(key, "a datetime")
	}

	pub fn require_datetime(&self, key: &str) -> Result<DateTime, ValueError> {
		self.opt_coerce(key, "a datetime")?.ok_or_else(|| self.missing(key, "a datetime"))
	}

	pub fn datetime_or(&self, key: &str, default: DateTime) -> Result<DateTime, ValueError> {
		Ok(self.opt_coerce(key, "a datetime")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::{Value, date::Date, datetime::DateTime, time::Time};

	#[test]
	fn casts_datetime_values() {
		let dt = DateTime::from_nanos(1_700_000_000_000_000_000);
		let cfg = config(vec![("dt", Value::DateTime(dt))]);
		assert_eq!(cfg.datetime("dt").unwrap(), Some(dt));
	}

	#[test]
	fn rejects_other_temporal() {
		let cfg = config(vec![
			("d", Value::Date(Date::new(2024, 1, 1).unwrap())),
			("t", Value::Time(Time::midnight())),
		]);
		assert_eq!(rejected(cfg.datetime("d"), "d"), "CONV_006", "a date does not coerce to a datetime");
		assert_eq!(rejected(cfg.datetime("t"), "t"), "CONV_006", "a time does not coerce to a datetime");
	}

	#[test]
	fn or_and_require_behavior() {
		let dt = DateTime::from_nanos(1_700_000_000_000_000_000);
		let default = DateTime::from_nanos(0);
		let cfg = config(vec![("present", Value::DateTime(dt))]);
		assert_eq!(cfg.datetime_or("present", default).unwrap(), dt);
		assert_eq!(cfg.datetime_or("absent", default).unwrap(), default);
		assert_eq!(cfg.require_datetime("present").unwrap(), dt);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_datetime("k"), "k"), "CONV_005");
	}
}
