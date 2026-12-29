// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{hash::DefaultHasher, ptr};

use postcard::{from_bytes, to_allocvec};
use serde_json::{from_str, to_string};

use super::*;
use crate::value::value_type::{ValueType, field::FieldType, scalar::ScalarType};

const IDS: ValueType = ValueType::DictionaryId(ScalarType::Utf8);

fn hash_of<T: Hash>(part: &T) -> u64 {
	let mut hasher = DefaultHasher::new();
	part.hash(&mut hasher);
	hasher.finish()
}

#[test]
fn a_type_interned_twice_gets_one_id() {
	// Without dedupe by content, equal types differ under `==`, land in two slots of a hash map, and are held
	// twice.
	let first = Interned::of(TypeSpec::optional(ValueType::Int64));
	let second = Interned::of(TypeSpec::optional(ValueType::Int64));
	assert_eq!(first, second);
	assert_eq!(hash_of(&first), hash_of(&second));
	assert!(ptr::eq(&*first, &*second), "equal parts alive at once must be one part");
	assert_eq!(ValueType::list(TypeSpec::bare(ValueType::Utf8)), ValueType::list_of(ValueType::Utf8));
}

#[test]
fn different_types_get_different_ids() {
	// An index that merged distinct parts would make List(Int64) equal List(Utf8).
	assert_ne!(ValueType::list_of(ValueType::Int64), ValueType::list_of(ValueType::Utf8));
	assert_ne!(ValueType::enum_named("color"), ValueType::enum_named("shape"));
	assert_ne!(
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int64)]),
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int64), TypeSpec::bare(ValueType::Int64)])
	);
}

#[test]
fn ordering_follows_the_resolved_entries_not_the_ids() {
	// Ordering by address would depend on which type a process happened to make first.
	let made_first = ValueType::enum_named("ordering_zzz_made_first");
	let made_second = ValueType::enum_named("ordering_aaa_made_second");
	assert!(made_second < made_first);
	assert_eq!(made_first.cmp(&ValueType::enum_named("ordering_zzz_made_first")), Ordering::Equal);
}

#[test]
fn an_interned_part_hashes_exactly_as_its_content() {
	// A hash by address would put equal types from two processes, or from a loaded library, in different slots.
	let fields: RecordFields = vec![("a".to_string(), TypeSpec::bare(ValueType::Int64))];
	assert_eq!(hash_of(&Interned::of(fields.clone())), hash_of(&fields));
	assert_eq!(hash_of(&Interned::of("color".to_string())), hash_of(&"color".to_string()));
}

#[test]
fn serde_writes_the_full_type_and_reads_it_back() {
	// Writing an address or an index would make the encoding mean a different type in another process.
	let ty = ValueType::record(vec![
		("a".to_string(), TypeSpec::bare(ValueType::list_of(ValueType::Int64))),
		("b".to_string(), TypeSpec::optional(ValueType::DictionaryId(ScalarType::Utf8))),
		("c".to_string(), TypeSpec::bare(ValueType::enum_named("color"))),
		("d".to_string(), TypeSpec::bare(ValueType::tuple(vec![TypeSpec::bare(ValueType::Bool)]))),
	]);
	let json = to_string(&ty).unwrap();
	assert!(json.contains("Int64") && json.contains("Utf8") && json.contains("color"), "serde wrote {json}");
	let back: ValueType = from_str(&json).unwrap();
	assert_eq!(back, ty);
	let bytes = to_allocvec(&ty).unwrap();
	assert_eq!(from_bytes::<ValueType>(&bytes).unwrap(), ty);
}

#[test]
fn a_seeded_constant_resolves_and_dedupes_through_the_hooks() {
	// A type built in a constant must equal the same type built while running, or const dictionary columns never
	// match.
	let parsed: FieldType = "DictionaryId(Utf8)".parse().unwrap();
	assert_eq!(IDS, parsed.value_type);
	assert_eq!(hash_of(&IDS), hash_of(&parsed.value_type));
	assert_ne!(IDS, ValueType::DictionaryId(ScalarType::Int64));
}
