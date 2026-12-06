// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::value_type::ValueType;

fn opt(inner: ValueType) -> ValueType {
	ValueType::Option(Box::new(inner))
}

fn digest() -> ValueType {
	ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: 10_000,
	}
}

#[test]
fn every_scalar_type_and_its_option_is_scalar() {
	let scalars = [
		ValueType::Boolean,
		ValueType::Float4,
		ValueType::Float64,
		ValueType::Int1,
		ValueType::Int2,
		ValueType::Int4,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Utf8,
		ValueType::Uint1,
		ValueType::Uint2,
		ValueType::Uint4,
		ValueType::Uint64,
		ValueType::Uint128,
		ValueType::Date,
		ValueType::DateTime,
		ValueType::Time,
		ValueType::Duration,
		ValueType::IdentityId,
		ValueType::Uuid4,
		ValueType::Uuid7,
		ValueType::Blob,
		ValueType::DECIMAL,
		ValueType::DictionaryId,
	];
	for ty in scalars {
		assert!(ty.is_scalar(), "{ty:?} must be scalar");
		assert!(opt(ty.clone()).is_scalar(), "Option({ty:?}) must be scalar");
	}
}

#[test]
fn any_list_record_tuple_digest_and_their_options_are_not_scalar() {
	let composites = [
		ValueType::Any,
		ValueType::List(Box::new(ValueType::Int4)),
		ValueType::Record(vec![("a".to_string(), ValueType::Int4)]),
		ValueType::Tuple(vec![ValueType::Int4, ValueType::Utf8]),
		digest(),
	];
	for ty in composites {
		assert!(!ty.is_scalar(), "{ty:?} must not be scalar");
		assert!(!opt(ty.clone()).is_scalar(), "Option({ty:?}) must not be scalar");
	}
}
