// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Debug, Display, Formatter},
};

use serde::{Deserialize, Serialize};

use crate::value::{
	constraint::bytes::FieldBytes, dictionary::DictionaryId, sumtype::SumTypeId, value_type::ValueType,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldType {
	pub value_type: ValueType,
	pub optional: bool,
	pub bytes_max: Option<FieldBytes>,
	pub dictionary_id: Option<DictionaryId>,
	pub sumtype: Option<SumTypeId>,
	#[serde(skip)]
	pub none_only: bool,
}

impl FieldType {
	pub const fn optional_any() -> Self {
		FieldType {
			value_type: ValueType::Any,
			optional: true,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		}
	}

	pub const fn none_only() -> Self {
		FieldType {
			value_type: ValueType::Any,
			optional: true,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: true,
		}
	}

	pub fn is_optional_any(&self) -> bool {
		self.none_only || *self == Self::optional_any()
	}
}

impl Debug for FieldType {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		let mut printed = f.debug_struct("FieldType");
		printed.field("value_type", &self.value_type)
			.field("optional", &self.optional)
			.field("bytes_max", &self.bytes_max)
			.field("dictionary_id", &self.dictionary_id)
			.field("sumtype", &self.sumtype);
		if self.none_only {
			printed.field("none_only", &self.none_only);
		}
		printed.finish()
	}
}

impl Display for FieldType {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		if self.optional {
			write!(f, "Option({})", self.value_type)
		} else {
			write!(f, "{}", self.value_type)
		}
	}
}

impl From<ValueType> for FieldType {
	fn from(value_type: ValueType) -> Self {
		FieldType {
			value_type,
			optional: false,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		}
	}
}

pub fn is_sumtype_tag_type(field_type: &FieldType) -> bool {
	field_type.sumtype.is_some() && field_type.value_type == ValueType::Uint8
}

pub fn enum_position<'a>(
	mut columns: impl Iterator<Item = (&'a str, &'a FieldType)>,
	is_wanted: impl Fn(&str) -> bool,
) -> Option<usize> {
	columns.position(|(name, field_type)| {
		is_sumtype_tag_type(field_type) && name.strip_suffix("_tag").is_some_and(&is_wanted)
	})
}

#[cfg(test)]
mod tests;
