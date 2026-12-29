// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::hash::DefaultHasher;

use postcard::{from_bytes, to_allocvec};
use serde_json::{from_str, to_string};

use super::*;
use crate::value::value_type::ValueType;

const IDS: ValueType = ValueType::dictionary_id_bare(ValueType::Utf8);

const SCALARS: [ValueType; 23] = [
	ValueType::Bool,
	ValueType::Float32,
	ValueType::Float64,
	ValueType::Int8,
	ValueType::Int16,
	ValueType::Int32,
	ValueType::Int64,
	ValueType::Int128,
	ValueType::Uint8,
	ValueType::Uint16,
	ValueType::Uint32,
	ValueType::Uint64,
	ValueType::Uint128,
	ValueType::Utf8,
	ValueType::Date,
	ValueType::DateTime,
	ValueType::Time,
	ValueType::Duration,
	ValueType::IdentityId,
	ValueType::Uuid4,
	ValueType::Uuid7,
	ValueType::Blob,
	ValueType::Any,
];

fn hash_of(ty: &TypeRef) -> u64 {
	let mut hasher = DefaultHasher::new();
	ty.hash(&mut hasher);
	hasher.finish()
}

#[test]
fn a_type_interned_twice_gets_one_id() {
	// Without dedupe by content, equal types differ under `==` and land in two slots of a hash map.
	let first = TypeRef::of(TypeEntry::Spec(TypeSpec::optional(ValueType::Int64)));
	let second = TypeRef::of(TypeEntry::Spec(TypeSpec::optional(ValueType::Int64)));
	assert_eq!(first, second);
	assert_eq!(hash_of(&first), hash_of(&second));
	assert_eq!(ValueType::list(TypeSpec::bare(ValueType::Utf8)), ValueType::list_of(ValueType::Utf8));
}

#[test]
fn different_types_get_different_ids() {
	// A table that merged distinct entries would make List(Int64) equal List(Utf8).
	assert_ne!(ValueType::list_of(ValueType::Int64), ValueType::list_of(ValueType::Utf8));
	assert_ne!(ValueType::enum_named("color"), ValueType::enum_named("shape"));
}

#[test]
fn ordering_follows_the_resolved_entries_not_the_ids() {
	// Ordering by id would depend on which type a process happened to intern first.
	let made_first = ValueType::enum_named("ordering_zzz_made_first");
	let made_second = ValueType::enum_named("ordering_aaa_made_second");
	assert!(made_second < made_first);
	assert_eq!(made_first.cmp(&ValueType::enum_named("ordering_zzz_made_first")), Ordering::Equal);
}

#[test]
#[should_panic(expected = "is not a field list")]
fn asking_a_spec_entry_for_fields_panics() {
	// Reading the wrong entry kind is a programming error and must not return an empty list.
	TypeRef::of(TypeEntry::Spec(TypeSpec::bare(ValueType::Int8))).fields();
}

#[test]
fn serde_writes_the_full_type_and_reads_it_back() {
	// Writing the id would make the encoding mean a different type in another process.
	let ty = ValueType::record(vec![
		("a".to_string(), TypeSpec::bare(ValueType::list_of(ValueType::Int64))),
		("b".to_string(), TypeSpec::optional(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))),
	]);
	let json = to_string(&ty).unwrap();
	assert!(json.contains("Int64") && json.contains("Utf8"), "serde wrote {json}");
	let back: ValueType = from_str(&json).unwrap();
	assert_eq!(back, ty);
	let bytes = to_allocvec(&ty).unwrap();
	assert_eq!(from_bytes::<ValueType>(&bytes).unwrap(), ty);
}

#[test]
fn every_seeded_scalar_resolves_to_its_bare_spec_and_dedupes_to_its_fixed_id() {
	// A constant pointing at the wrong fixed entry would make TypeRef::UTF8 resolve to another type.
	for ty in SCALARS {
		let seeded = TypeRef::bare(ty.clone());
		assert_eq!(seeded.spec(), &TypeSpec::bare(ty.clone()), "{ty:?} resolves to its own bare spec");
		assert_eq!(
			TypeRef::of(TypeEntry::Spec(TypeSpec::bare(ty.clone()))),
			seeded,
			"{ty:?} dedupes to its fixed entry"
		);
	}
	assert_eq!(
		ValueType::dictionary_id_bare(ValueType::Utf8),
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))
	);
}

#[test]
fn a_seeded_constant_resolves_and_dedupes_through_the_hooks() {
	// A type built in a constant must equal the same type built while running, or const dictionary columns never
	// match.
	assert_eq!(IDS, ValueType::DictionaryId(TypeRef::UTF8));
	assert_ne!(TypeRef::bare(ValueType::Int64), TypeRef::UTF8);
}
