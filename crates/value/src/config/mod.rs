// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use crate::{
	error::{TypeError, ValueError},
	value::{
		Value,
		try_from::{FromValueError, TryFromValue, TryFromValueCoerce},
	},
};

pub mod bool;
pub mod date;
pub mod datetime;
pub mod decimal;
pub mod dictionary;
pub mod duration;
pub mod f32;
pub mod f64;
pub mod i128;
pub mod i16;
pub mod i32;
pub mod i64;
pub mod i8;
pub mod identity;
pub mod string;
pub mod time;
pub mod u128;
pub mod u16;
pub mod u32;
pub mod u64;
pub mod u8;
pub mod usize;

#[derive(Debug, Clone)]
pub struct ExtensionParams {
	name: String,
	values: HashMap<String, Value>,
}

impl ExtensionParams {
	pub fn new(name: impl Into<String>, values: HashMap<String, Value>) -> Self {
		Self {
			name: name.into(),
			values,
		}
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn get(&self, key: &str) -> Option<&Value> {
		self.values.get(key)
	}

	pub fn contains(&self, key: &str) -> bool {
		self.values.contains_key(key)
	}

	pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
		self.values.iter()
	}

	fn opt<T: TryFromValue>(&self, key: &str, expected: &'static str) -> Result<Option<T>, ValueError> {
		match self.values.get(key) {
			None
			| Some(Value::None {
				..
			}) => Ok(None),
			Some(value) => T::try_from_value(value)
				.map(Some)
				.map_err(|error| self.invalid(key, expected, value, error)),
		}
	}

	fn opt_coerce<T: TryFromValueCoerce>(
		&self,
		key: &str,
		expected: &'static str,
	) -> Result<Option<T>, ValueError> {
		match self.values.get(key) {
			None
			| Some(Value::None {
				..
			}) => Ok(None),
			Some(value) => T::try_from_value_coerce(value)
				.map(Some)
				.map_err(|error| self.invalid(key, expected, value, error)),
		}
	}

	fn missing(&self, key: &str, expected: &'static str) -> ValueError {
		TypeError::ParamMissing {
			operator: self.name.clone(),
			key: key.to_string(),
			expected,
		}
		.into()
	}

	fn invalid(&self, key: &str, expected: &'static str, value: &Value, error: FromValueError) -> ValueError {
		match error {
			FromValueError::TypeMismatch {
				..
			} => TypeError::ParamTypeMismatch {
				operator: self.name.clone(),
				key: key.to_string(),
				expected,
				found: value.get_type(),
			}
			.into(),
			FromValueError::OutOfRange {
				value,
				target_type,
			} => TypeError::ParamOutOfRange {
				operator: self.name.clone(),
				key: key.to_string(),
				value,
				target: target_type,
			}
			.into(),
		}
	}
}

#[cfg(test)]
pub(super) mod testutil {
	use std::{collections::HashMap, fmt::Debug};

	use super::ExtensionParams;
	use crate::{error::ValueError, value::Value};

	pub fn config(pairs: Vec<(&str, Value)>) -> ExtensionParams {
		let values: HashMap<String, Value> = pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
		ExtensionParams::new("test_op", values)
	}

	pub fn rejected<T: Debug>(result: Result<T, ValueError>, key: &str) -> String {
		// The error must name the key it refused, otherwise a misconfigured view cannot be traced to its param.
		let error = result.unwrap_err();
		assert!(error.message.contains(&format!("'{key}'")), "{} does not name '{key}'", error.message);
		error.code.clone()
	}
}

#[cfg(test)]
mod tests {
	use super::testutil::config;
	use crate::value::Value;

	#[test]
	fn a_missing_required_param_is_refused_with_operator_key_and_expected_type() {
		// A required param that is absent must fail with its full context, otherwise the operator runs
		// unconfigured.
		let error = config(vec![]).require_f64("max_leg_ratio").unwrap_err();
		assert_eq!(error.code, "CONV_005");
		assert_eq!(error.message, "test_op: required param 'max_leg_ratio' is missing, expected a number");
		assert_eq!(error.help.as_deref(), Some("Add the param to the operator's apply block"));
	}

	#[test]
	fn a_wrong_typed_param_is_refused_and_never_replaced_by_the_default() {
		// A present param of the wrong type must fail, otherwise the default silently hides a misconfigured
		// view.
		let cfg = config(vec![("max_leg_ratio", Value::utf8("abc"))]);
		let error = cfg.f64_or("max_leg_ratio", 1.5).unwrap_err();
		assert_eq!(error.code, "CONV_006");
		assert_eq!(error.message, "test_op: param 'max_leg_ratio' is Utf8, expected a number");
		assert_eq!(error.help.as_deref(), Some("Check the param's value in the operator's apply block"));
		assert_eq!(
			cfg.f64("max_leg_ratio").unwrap_err().code,
			"CONV_006",
			"the plain reader must refuse it too"
		);
		assert_eq!(
			cfg.require_f64("max_leg_ratio").unwrap_err().code,
			"CONV_006",
			"a wrong type is never reported as missing"
		);
	}

	#[test]
	fn an_out_of_range_param_is_refused_and_never_replaced_by_the_default() {
		// A value too large for the target must fail with the value and target, otherwise 300 quietly becomes
		// the default.
		let cfg = config(vec![("depth", Value::Uint2(300))]);
		let error = cfg.u8_or("depth", 10).unwrap_err();
		assert_eq!(error.code, "CONV_007");
		assert_eq!(error.message, "test_op: param 'depth' value 300 is out of range for u8");
		assert_eq!(error.help.as_deref(), Some("Check the param's value in the operator's apply block"));
	}

	#[test]
	fn a_none_param_reads_as_not_set() {
		// A param written as none must behave exactly like an absent key, otherwise spelling out none breaks
		// the view.
		let cfg = config(vec![("k", Value::none())]);
		assert_eq!(cfg.f64("k").unwrap(), None);
		assert_eq!(cfg.f64_or("k", 0.5).unwrap(), 0.5);
		assert_eq!(cfg.require_f64("k").unwrap_err().code, "CONV_005", "a required none param is missing");
	}

	#[test]
	fn an_absent_param_still_takes_the_default() {
		// An absent key must keep returning the default, otherwise every optional param becomes required.
		let cfg = config(vec![]);
		assert_eq!(cfg.f64("k").unwrap(), None);
		assert_eq!(cfg.f64_or("k", 0.5).unwrap(), 0.5);
		assert_eq!(cfg.str_or("k", "slot").unwrap(), "slot");
	}
}
