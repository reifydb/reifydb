// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::value_type::{ValueType, field::FieldType, type_spec::TypeSpec};

fn opt(inner: ValueType) -> FieldType {
	FieldType {
		optional: true,
		..FieldType::from(inner)
	}
}

fn digest() -> ValueType {
	ValueType::digest(ValueType::Float64, 10_000)
}

#[test]
fn every_scalar_type_and_its_option_is_scalar() {
	let scalars = [
		ValueType::Bool,
		ValueType::Float32,
		ValueType::Float64,
		ValueType::Int8,
		ValueType::Int16,
		ValueType::Int32,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Utf8,
		ValueType::Uint8,
		ValueType::Uint16,
		ValueType::Uint32,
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
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
	];
	for ty in scalars {
		assert!(ty.is_scalar(), "{ty:?} must be scalar");
		assert!(opt(ty.clone()).value_type.is_scalar(), "Option({ty:?}) must be scalar");
	}
}

#[test]
fn any_list_record_tuple_digest_and_their_options_are_not_scalar() {
	let composites = [
		ValueType::Any,
		ValueType::list_of(ValueType::Int32),
		ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))]),
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int32), TypeSpec::bare(ValueType::Utf8)]),
		digest(),
	];
	for ty in composites {
		assert!(!ty.is_scalar(), "{ty:?} must not be scalar");
		assert!(!opt(ty.clone()).value_type.is_scalar(), "Option({ty:?}) must not be scalar");
	}
}
