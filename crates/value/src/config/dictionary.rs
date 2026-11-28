// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{
	error::ValueError,
	value::{Value, dictionary::DictionaryEntryId, try_from::FromValueError, value_type::ValueType},
};

impl ExtensionParams {
	pub fn dictionary_id(&self, key: &str) -> Result<Option<DictionaryEntryId>, ValueError> {
		match self.get(key) {
			None
			| Some(Value::None {
				..
			}) => Ok(None),
			Some(value) => DictionaryEntryId::from_value(value).map(Some).ok_or_else(|| {
				self.invalid(
					key,
					"a dictionary id",
					value,
					FromValueError::TypeMismatch {
						expected: ValueType::DictionaryId,
						found: value.get_type(),
					},
				)
			}),
		}
	}

	pub fn require_dictionary_id(&self, key: &str) -> Result<DictionaryEntryId, ValueError> {
		self.dictionary_id(key)?.ok_or_else(|| self.missing(key, "a dictionary id"))
	}

	pub fn dictionary_id_or(&self, key: &str, default: DictionaryEntryId) -> Result<DictionaryEntryId, ValueError> {
		Ok(self.dictionary_id(key)?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::{Value, dictionary::DictionaryEntryId};

	#[test]
	fn casts_dictionary_id_values() {
		let id = DictionaryEntryId::U4(42);
		let cfg = config(vec![("id", Value::DictionaryId(id))]);
		assert_eq!(cfg.dictionary_id("id").unwrap(), Some(id));
	}

	#[test]
	fn maps_unsigned_integers_by_width() {
		let cfg = config(vec![("u1", Value::Uint1(7)), ("u4", Value::Uint4(42)), ("u16", Value::Uint16(99))]);
		assert_eq!(cfg.dictionary_id("u1").unwrap(), Some(DictionaryEntryId::U1(7)));
		assert_eq!(cfg.dictionary_id("u4").unwrap(), Some(DictionaryEntryId::U4(42)));
		assert_eq!(
			cfg.dictionary_id("u16").unwrap(),
			Some(DictionaryEntryId::U16(99)),
			"unsigned integers map to a dictionary id by their width"
		);
	}

	#[test]
	fn rejects_signed_and_non_numeric() {
		let cfg = config(vec![("i", Value::Int4(42)), ("b", Value::Boolean(true)), ("s", Value::utf8("42"))]);
		assert_eq!(
			rejected(cfg.dictionary_id("i"), "i"),
			"CONV_006",
			"a signed integer is not a dictionary id"
		);
		assert_eq!(rejected(cfg.dictionary_id("b"), "b"), "CONV_006", "a boolean is not a dictionary id");
		assert_eq!(rejected(cfg.dictionary_id("s"), "s"), "CONV_006", "a string is not a dictionary id");
	}

	#[test]
	fn or_and_require_behavior() {
		let id = DictionaryEntryId::U4(42);
		let default = DictionaryEntryId::U1(0);
		let cfg = config(vec![("present", Value::DictionaryId(id))]);
		assert_eq!(cfg.dictionary_id_or("present", default).unwrap(), id);
		assert_eq!(cfg.dictionary_id_or("absent", default).unwrap(), default);
		assert_eq!(cfg.require_dictionary_id("present").unwrap(), id);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_dictionary_id("k"), "k"), "CONV_005");
	}
}
