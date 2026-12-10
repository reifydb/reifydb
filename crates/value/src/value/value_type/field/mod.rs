// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use serde::{Deserialize, Serialize};

use crate::value::{
	constraint::bytes::FieldBytes, dictionary::DictionaryId, sumtype::SumTypeId, value_type::ValueType,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldType {
	pub value_type: ValueType,
	pub optional: bool,
	pub bytes_max: Option<FieldBytes>,
	pub dictionary_id: Option<DictionaryId>,
	pub sumtype: Option<SumTypeId>,
}

impl FieldType {
	pub const fn optional_any() -> Self {
		FieldType {
			value_type: ValueType::Any,
			optional: true,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
		}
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
		}
	}
}

pub fn is_sumtype_tag_type(field_type: &FieldType) -> bool {
	field_type.sumtype.is_some() && field_type.value_type == ValueType::Uint8
}

#[cfg(test)]
mod tests;
