// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::FieldType;
use crate::value::value_type::ValueType;

fn plain(value_type: ValueType) -> FieldType {
	FieldType {
		value_type: Some(value_type),
		..FieldType::default()
	}
}

#[test]
fn from_a_value_type_sets_only_the_value_type() {
	let optional = ValueType::Option(Box::new(ValueType::Utf8));
	assert_eq!(
		FieldType::from(optional.clone()),
		FieldType {
			value_type: Some(optional),
			bytes_max: None,
			dictionary_id: None,
			declared_type: None,
			sumtype: None,
		}
	);
	assert_eq!(FieldType::from(ValueType::Int32), plain(ValueType::Int32));
}
