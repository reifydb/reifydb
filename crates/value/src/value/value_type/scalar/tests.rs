// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::{ValueType, field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
};

const SCALARS: [ScalarType; 23] = [
	ScalarType::Bool,
	ScalarType::Float32,
	ScalarType::Float64,
	ScalarType::Int8,
	ScalarType::Int16,
	ScalarType::Int32,
	ScalarType::Int64,
	ScalarType::Int128,
	ScalarType::Utf8,
	ScalarType::Uint8,
	ScalarType::Uint16,
	ScalarType::Uint32,
	ScalarType::Uint64,
	ScalarType::Uint128,
	ScalarType::Date,
	ScalarType::DateTime,
	ScalarType::Time,
	ScalarType::Duration,
	ScalarType::IdentityId,
	ScalarType::Uuid4,
	ScalarType::Uuid7,
	ScalarType::Blob,
	ScalarType::Decimal {
		precision: Precision::new(20),
		scale: Scale::new(4),
	},
];

fn opt(inner: ValueType) -> FieldType {
	FieldType {
		optional: true,
		..FieldType::from(inner)
	}
}

fn digest() -> ValueType {
	ValueType::digest(ScalarType::Float64, 10_000)
}

#[test]
fn every_plain_type_and_its_option_is_a_key_type() {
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
		ValueType::DictionaryId(ScalarType::Utf8),
	];
	for ty in scalars {
		assert!(ty.is_key_type(), "{ty:?} must be a key type");
		assert!(opt(ty.clone()).value_type.is_key_type(), "Option({ty:?}) must be a key type");
	}
}

#[test]
fn any_list_record_tuple_digest_and_their_options_are_not_key_types() {
	let composites = [
		ValueType::Any,
		ValueType::list_of(ValueType::Int32),
		ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))]),
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int32), TypeSpec::bare(ValueType::Utf8)]),
		digest(),
	];
	for ty in composites {
		assert!(!ty.is_key_type(), "{ty:?} must not be a key type");
		assert!(!opt(ty.clone()).value_type.is_key_type(), "Option({ty:?}) must not be a key type");
	}
}

#[test]
fn every_scalar_type_is_its_own_value_type_and_comes_back_from_it() {
	// A scalar mapped to the wrong value type would make a text dictionary decode as another type.
	for scalar in SCALARS {
		let ty = scalar.value_type();
		assert_eq!(
			format!("{ty:?}"),
			format!("{scalar:?}"),
			"{scalar:?} must map to the type of the same name"
		);
		assert_eq!(ScalarType::try_from(&ty), Ok(scalar), "{ty:?} must come back as {scalar:?}");
		assert_eq!(scalar.to_string(), ty.to_string(), "{scalar:?} must print as its value type");
	}
	assert_eq!(
		ScalarType::Decimal {
			precision: Precision::new(20),
			scale: Scale::new(4),
		}
		.value_type(),
		ValueType::decimal(Precision::new(20), Scale::new(4)),
		"a decimal must keep its precision and scale"
	);
}

#[test]
fn any_nested_enum_dictionary_id_and_digest_types_are_not_scalar_types() {
	// A type with a pointer inside taken as scalar would bring a shared counter back into every dictionary value.
	let refused = [
		ValueType::Any,
		ValueType::list_of(ValueType::Int32),
		ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))]),
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int32)]),
		ValueType::enum_named("color"),
		ValueType::DictionaryId(ScalarType::Utf8),
		digest(),
	];
	for ty in refused {
		assert_eq!(ScalarType::try_from(&ty).map_err(|refused| refused.0), Err(ty.clone()), "{ty:?}");
	}
}

#[test]
fn a_dictionary_id_and_a_digest_parse_only_over_a_bare_scalar_type() {
	// A parser that let a nested or optional inner type through would build a type the engine cannot hold.
	let parse = |text: &str| text.parse::<FieldType>().map(|field| field.value_type);
	assert_eq!(parse("DictionaryId(Utf8)"), Ok(ValueType::DictionaryId(ScalarType::Utf8)));
	assert_eq!(parse("Digest(Float64, 0.01)"), Ok(digest()));
	assert_eq!(
		parse("Digest(Any, 0.01)"),
		Ok(ValueType::Digest {
			inner: None,
			accuracy: 10_000,
		}),
		"a digest of an untyped input must parse back from what it prints"
	);
	for refused in [
		"DictionaryId(List(Int32))",
		"DictionaryId(Option(Utf8))",
		"DictionaryId(Enum(color))",
		"DictionaryId(DictionaryId(Utf8))",
		"DictionaryId(Any)",
		"Digest(List(Int32), 0.01)",
		"Digest(Enum(color), 0.01)",
	] {
		assert_eq!(parse(refused), Err(()), "{refused} must not parse");
	}
}

#[test]
fn a_scalar_type_and_a_type_spec_stay_small() {
	// A scalar type that grew a pointer, or a handle wider than one pointer, would undo the memory this shape buys.
	assert!(size_of::<ScalarType>() <= 4, "ScalarType is {} bytes", size_of::<ScalarType>());
	assert!(size_of::<ValueType>() <= 16, "ValueType is {} bytes", size_of::<ValueType>());
	assert!(size_of::<TypeSpec>() <= 24, "TypeSpec is {} bytes", size_of::<TypeSpec>());
}
