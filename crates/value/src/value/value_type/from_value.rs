// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	value_type::{ValueType, type_spec::TypeSpec},
};

impl From<&Value> for ValueType {
	fn from(value: &Value) -> Self {
		match value {
			Value::None {
				inner,
			} => inner.clone(),
			Value::Bool(_) => ValueType::Bool,
			Value::Float32(_) => ValueType::Float32,
			Value::Float64(_) => ValueType::Float64,
			Value::Int8(_) => ValueType::Int8,
			Value::Int16(_) => ValueType::Int16,
			Value::Int32(_) => ValueType::Int32,
			Value::Int64(_) => ValueType::Int64,
			Value::Int128(_) => ValueType::Int128,
			Value::Utf8(_) => ValueType::Utf8,
			Value::Enum(value) => ValueType::Enum(value.r#enum.clone()),
			Value::Uint8(_) => ValueType::Uint8,
			Value::Uint16(_) => ValueType::Uint16,
			Value::Uint32(_) => ValueType::Uint32,
			Value::Uint64(_) => ValueType::Uint64,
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
				let value_type = items.first().map(ValueType::from).unwrap_or(ValueType::Any);
				let optional = items.iter().any(Value::is_none);
				ValueType::List(Box::new(TypeSpec {
					value_type,
					optional,
				}))
			}
			Value::Record(fields) => ValueType::Record(
				fields.iter()
					.map(|(k, v)| {
						(
							k.clone(),
							TypeSpec {
								value_type: ValueType::from(v),
								optional: v.is_none(),
							},
						)
					})
					.collect(),
			),
			Value::Tuple(items) => ValueType::Tuple(
				items.iter()
					.map(|v| TypeSpec {
						value_type: ValueType::from(v),
						optional: v.is_none(),
					})
					.collect(),
			),
			Value::Digest(digest) => ValueType::Digest {
				inner: Box::new(digest.inner().clone()),
				accuracy: digest.accuracy(),
			},
		}
	}
}
