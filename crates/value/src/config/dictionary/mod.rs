// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{
	error::{TypeError, ValueError},
	value::{Value, dictionary::DictionaryEntryId},
};

impl ExtensionParams {
	pub fn dictionary_id(&self, key: &str) -> Result<Option<DictionaryEntryId>, ValueError> {
		match self.get(key)? {
			None
			| Some(Value::None {
				..
			}) => Ok(None),
			Some(value) => DictionaryEntryId::from_value(value).map(Some).ok_or_else(|| {
				TypeError::ParamTypeMismatch {
					operator: self.name.clone(),
					key: key.to_string(),
					expected: "a dictionary id",
					found: value.get_type(),
				}
				.into()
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
mod tests;
