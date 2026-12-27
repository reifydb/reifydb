// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{ColumnReadReason, Diagnostic},
	fragment::Fragment,
	value::{
		dictionary::capacity::DictionaryCapacity,
		value_type::{ValueType, name_length::TypeNameLength, size::TypeSize},
	},
};

pub(crate) fn serde_deserialize(message: String) -> Diagnostic {
	Diagnostic {
		code: "SERDE_001".to_string(),
		rql: None,
		message: format!("Serde deserialization error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check data format and structure".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn serde_serialize(message: String) -> Diagnostic {
	Diagnostic {
		code: "SERDE_002".to_string(),
		rql: None,
		message: format!("Serde serialization error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check data format and structure".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn serde_keycode(message: String) -> Diagnostic {
	Diagnostic {
		code: "SERDE_003".to_string(),
		rql: None,
		message: format!("Keycode serialization error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check keycode data and format".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn depth_max_exceeded() -> Diagnostic {
	Diagnostic {
		code: "SERDE_004".to_string(),
		rql: None,
		message: "maximum nesting depth exceeded".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Reduce the nesting depth of the value".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn type_name_too_long(max: TypeNameLength, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CONV_008".to_string(),
		rql: None,
		message: format!("the name inside a type is longer than {} bytes", max.bytes()),
		column: None,
		fragment,
		label: Some("name is too long".to_string()),
		help: Some("use a shorter name, or keep the long text in a value".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn type_too_large(max: TypeSize, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CONV_009".to_string(),
		rql: None,
		message: format!("a type is larger than {} bytes", max.bytes()),
		column: None,
		fragment,
		label: Some("type is too large".to_string()),
		help: Some("use fewer fields or shorter names, or split the value into several".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn column_read(column_type: ValueType, target: &'static str, reason: ColumnReadReason) -> Diagnostic {
	Diagnostic {
		code: "CONV_004".to_string(),
		rql: None,
		message: format!("cannot read {} as {}: {}", column_type, target, reason),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Read the column as a type that holds its values".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn dictionary_capacity_exceeded(
	id_type: ValueType,
	value: u128,
	value_max: DictionaryCapacity,
) -> Diagnostic {
	Diagnostic {
		code: "DICT_001".to_string(),
		rql: None,
		message: format!(
			"dictionary entry ID {} exceeds maximum {} for type {}",
			value,
			value_max.ids(),
			id_type
		),
		column: None,
		fragment: Fragment::None,
		label: Some(format!("{} capacity exceeded", id_type)),
		help: Some(
			"use a larger ID type (e.g., Uint16 instead of Uint8) when creating the dictionary".to_string()
		),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
