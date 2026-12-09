// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::value::{
	constraint::bytes::FieldBytes, dictionary::DictionaryId, sumtype::SumTypeId, value_type::ValueType,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldType {
	pub value_type: Option<ValueType>,
	pub bytes_max: Option<FieldBytes>,
	pub dictionary_id: Option<DictionaryId>,
	pub declared_type: Option<ValueType>,
	pub sumtype: Option<SumTypeId>,
}

impl From<ValueType> for FieldType {
	fn from(value_type: ValueType) -> Self {
		let declared_type = match value_type.inner_type() {
			compound @ (ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)) => {
				Some(compound.clone())
			}
			_ => None,
		};
		FieldType {
			value_type: Some(value_type),
			declared_type,
			..FieldType::default()
		}
	}
}

pub fn is_sumtype_tag_type(field_type: &FieldType) -> bool {
	field_type.sumtype.is_some()
		&& matches!(field_type.value_type.as_ref().map(ValueType::inner_type), Some(ValueType::Uint8))
}

#[cfg(test)]
mod tests;
