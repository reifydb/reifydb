// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::duration::Duration};

impl ExtensionParams {
	pub fn duration(&self, key: &str) -> Result<Option<Duration>, ValueError> {
		self.opt(key, "a duration")
	}

	pub fn require_duration(&self, key: &str) -> Result<Duration, ValueError> {
		self.opt(key, "a duration")?.ok_or_else(|| self.missing(key, "a duration"))
	}

	pub fn duration_or(&self, key: &str, default: Duration) -> Result<Duration, ValueError> {
		Ok(self.opt(key, "a duration")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::{Value, duration::Duration, time::Time};

	#[test]
	fn casts_duration_values() {
		let d = Duration::from_seconds(60).unwrap();
		let cfg = config(vec![("d", Value::Duration(d))]);
		assert_eq!(cfg.duration("d").unwrap(), Some(d));
	}

	#[test]
	fn rejects_other_temporal_and_numeric() {
		let cfg = config(vec![("t", Value::Time(Time::midnight())), ("n", Value::Uint8(60))]);
		assert_eq!(rejected(cfg.duration("t"), "t"), "CONV_006", "a time does not coerce to a duration");
		assert_eq!(rejected(cfg.duration("n"), "n"), "CONV_006", "a raw integer does not coerce to a duration");
	}

	#[test]
	fn rejects_duration_literal_string() {
		let cfg = config(vec![("d", Value::utf8("1m")), ("sub", Value::utf8("1s"))]);
		assert_eq!(rejected(cfg.duration("d"), "d"), "CONV_006", "a duration literal string is not a duration");
		assert_eq!(
			rejected(cfg.duration("sub"), "sub"),
			"CONV_006",
			"a sub-minute duration literal string is not a duration either"
		);
		assert_eq!(
			rejected(cfg.duration_or("sub", Duration::from_seconds(1).unwrap()), "sub"),
			"CONV_006",
			"a string is refused rather than parsed sub-minute"
		);
	}

	#[test]
	fn require_errors_on_duration_literal_string() {
		let cfg = config(vec![("d", Value::utf8("1m"))]);
		assert_eq!(rejected(cfg.require_duration("d"), "d"), "CONV_006");
	}

	#[test]
	fn accepts_sub_minute_duration_value() {
		let sub = Duration::from_seconds(1).unwrap();
		let cfg = config(vec![("sub", Value::Duration(sub))]);
		assert_eq!(
			cfg.require_duration("sub").unwrap(),
			sub,
			"a sub-minute duration must stay sub-minute, not round up"
		);
	}

	#[test]
	fn or_and_require_behavior() {
		let d = Duration::from_seconds(60).unwrap();
		let default = Duration::zero();
		let cfg = config(vec![("present", Value::Duration(d))]);
		assert_eq!(cfg.duration_or("present", default).unwrap(), d);
		assert_eq!(cfg.duration_or("absent", default).unwrap(), default);
		assert_eq!(cfg.require_duration("present").unwrap(), d);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_duration("k"), "k"), "CONV_005");
	}
}
