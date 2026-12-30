// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, hash_map};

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

#[derive(Debug, Clone, PartialEq)]
pub struct ExtensionParams {
	name: String,
	values: HashMap<String, Value>,
	declared: Option<Vec<String>>,
}

impl ExtensionParams {
	pub fn new(name: impl Into<String>, values: HashMap<String, Value>) -> Self {
		Self {
			name: name.into(),
			values,
			declared: None,
		}
	}

	pub fn declaring<'a>(&self, names: impl IntoIterator<Item = &'a str>) -> Self {
		Self {
			declared: Some(names.into_iter().map(str::to_string).collect()),
			..self.clone()
		}
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn get(&self, key: &str) -> Result<Option<&Value>, ValueError> {
		self.check_declared(key)?;
		Ok(self.values.get(key))
	}

	pub fn contains(&self, key: &str) -> Result<bool, ValueError> {
		Ok(self.get(key)?.is_some())
	}

	pub fn iter(&self) -> hash_map::Iter<'_, String, Value> {
		self.values.iter()
	}

	fn opt<T: TryFromValue>(&self, key: &str, expected: &'static str) -> Result<Option<T>, ValueError> {
		match self.get(key)? {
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
		match self.get(key)? {
			None
			| Some(Value::None {
				..
			}) => Ok(None),
			Some(value) => T::try_from_value_coerce(value)
				.map(Some)
				.map_err(|error| self.invalid(key, expected, value, error)),
		}
	}

	fn check_declared(&self, key: &str) -> Result<(), ValueError> {
		match &self.declared {
			Some(declared) if !declared.iter().any(|name| name == key) => Err(TypeError::ParamUndeclared {
				operator: self.name.clone(),
				key: key.to_string(),
			}
			.into()),
			_ => Ok(()),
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
			FromValueError::NoneValue {
				..
			} => panic!("parameter {key} of {} reached conversion as none", self.name),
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
pub(crate) mod tests;
