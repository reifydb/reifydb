// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

impl From<&Value> for ValueType {
	fn from(value: &Value) -> Self {
		match value {
			Value::None {
				inner,
			} => ValueType::Option(Box::new(inner.clone())),
			Value::Boolean(_) => ValueType::Boolean,
			Value::Float4(_) => ValueType::Float4,
			Value::Float8(_) => ValueType::Float8,
			Value::Int1(_) => ValueType::Int1,
			Value::Int2(_) => ValueType::Int2,
			Value::Int4(_) => ValueType::Int4,
			Value::Int8(_) => ValueType::Int8,
			Value::Int128(_) => ValueType::Int128,
			Value::Utf8(_) => ValueType::Utf8,
			Value::Enum(value) => ValueType::Enum(value.r#enum.clone()),
			Value::Uint1(_) => ValueType::Uint1,
			Value::Uint2(_) => ValueType::Uint2,
			Value::Uint4(_) => ValueType::Uint4,
			Value::Uint8(_) => ValueType::Uint8,
			Value::Uint128(_) => ValueType::Uint128,
			Value::Date(_) => ValueType::Date,
			Value::DateTime(_) => ValueType::DateTime,
			Value::Time(_) => ValueType::Time,
			Value::Duration(_) => ValueType::Duration,
			Value::IdentityId(_) => ValueType::IdentityId,
			Value::Uuid4(_) => ValueType::Uuid4,
			Value::Uuid7(_) => ValueType::Uuid7,
			Value::Blob(_) => ValueType::Blob,
			Value::Decimal(decimal) => ValueType::decimal(Precision::MAX, Scale::new(decimal.scale())),
			Value::Any(_) => ValueType::Any,
			Value::DictionaryId(_) => ValueType::DictionaryId,
			Value::Type(t) => t.clone(),
			Value::List(items) => {
				let element_type = items.first().map(ValueType::from).unwrap_or(ValueType::Any);
				ValueType::list_of(element_type)
			}
			Value::Record(fields) => {
				ValueType::Record(fields.iter().map(|(k, v)| (k.clone(), ValueType::from(v))).collect())
			}
			Value::Tuple(items) => ValueType::Tuple(items.iter().map(ValueType::from).collect()),
			Value::Digest(digest) => ValueType::Digest {
				inner: Box::new(digest.inner().clone()),
				accuracy: digest.accuracy(),
			},
		}
	}
}
