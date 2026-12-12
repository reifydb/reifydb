// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use serde_json::{from_str, to_string};

use super::*;
use crate::value::value_type::ValueType;

#[test]
fn a_type_interned_twice_gets_one_id() {
	// Without dedupe, equal types get two ids and `==` on ValueType, which compares ids, says they differ.
	let first = TypeRef::of(TypeEntry::Spec(TypeSpec::optional(ValueType::Int64)));
	let second = TypeRef::of(TypeEntry::Spec(TypeSpec::optional(ValueType::Int64)));
	assert_eq!(first.0, second.0);
	assert_eq!(ValueType::list(TypeSpec::bare(ValueType::Utf8)), ValueType::list_of(ValueType::Utf8));
}

#[test]
fn different_types_get_different_ids() {
	// A table that merged distinct entries would make List(Int64) equal List(Utf8).
	assert_ne!(ValueType::list_of(ValueType::Int64), ValueType::list_of(ValueType::Utf8));
	assert_ne!(ValueType::enum_named("color"), ValueType::enum_named("shape"));
}

#[test]
fn an_entry_never_moves_while_the_table_grows() {
	// A Vec-backed table reallocates on growth and leaves an earlier &'static dangling.
	let early = TypeRef::of(TypeEntry::Name("an_entry_never_moves_early".to_string()));
	let held: &'static TypeEntry = early.get();
	let address = held as *const TypeEntry;
	for index in 0..5000 {
		TypeRef::of(TypeEntry::Name(format!("an_entry_never_moves_{index}")));
	}
	assert_eq!(early.get() as *const TypeEntry, address);
	assert_eq!(held, &TypeEntry::Name("an_entry_never_moves_early".to_string()));
	assert_eq!(
		TypeRef::of(TypeEntry::Name("an_entry_never_moves_4999".to_string())).name(),
		"an_entry_never_moves_4999"
	);
}

#[test]
fn ids_spanning_every_chunk_boundary_resolve_to_their_own_entry() {
	// An off-by-one in the chunk math would return a neighbour's entry right at a boundary.
	let refs: Vec<(String, TypeRef)> = (0..300)
		.map(|index| {
			let name = format!("chunk_boundary_{index}");
			(name.clone(), TypeRef::of(TypeEntry::Name(name)))
		})
		.collect();
	for (name, r) in refs {
		assert_eq!(r.name(), name);
	}
	for id in [0u32, 63, 64, 191, 192, 447, 448, u32::MAX - 64] {
		let (chunk, offset, size) = locate(id);
		assert!(chunk < CHUNKS && offset < size, "id {id} lands outside its chunk");
	}
}

#[test]
fn the_table_is_installed_only_after_install_and_then_resolves_through_the_hooks() {
	// A library that silently used its own table would report installed without an install.
	assert!(!type_table_installed());
	install_type_table(host_type_table_hooks());
	assert!(type_table_installed());
	let spec = TypeSpec::bare(ValueType::list_of(ValueType::Uint8));
	let through_hooks = TypeRef::of(TypeEntry::Spec(spec));
	assert_eq!(through_hooks.0, HOST_TABLE.add(TypeEntry::Spec(spec)));
	assert_eq!(through_hooks.spec(), spec);
}

#[test]
fn the_intern_hook_dedupes_against_entries_made_in_host_code() {
	// A hook that decoded into a fresh entry instead of the shared table would hand a library a second id.
	let entry = TypeEntry::Fields(vec![("hook_field".to_string(), TypeSpec::optional(ValueType::Utf8))]);
	let host = HOST_TABLE.add(entry.clone());
	let bytes = to_allocvec(&entry).unwrap();
	let hooked = (host_type_table_hooks().intern)(bytes.as_ptr(), bytes.len());
	assert_eq!(hooked, host);
	assert_eq!((host_type_table_hooks().get)(hooked), HOST_TABLE.get(host) as *const TypeEntry);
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
	// A seed order out of step with the constants would make TypeRef::UTF8 resolve to another type.
	for ty in SEEDED {
		let seeded = TypeRef::bare(ty);
		assert_eq!(seeded.spec(), TypeSpec::bare(ty), "{ty:?} resolves to its own bare spec");
		assert_eq!(TypeRef::of(TypeEntry::Spec(TypeSpec::bare(ty))), seeded, "{ty:?} dedupes to its seeded id");
	}
	assert_eq!(
		ValueType::dictionary_id_bare(ValueType::Utf8),
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))
	);
}

#[test]
fn a_seeded_constant_resolves_and_dedupes_through_the_hooks() {
	// A library resolves seeded ids through the host hooks, so the host must seed before it answers any id.
	const IDS: ValueType = ValueType::dictionary_id_bare(ValueType::Utf8);
	let hooks = host_type_table_hooks();
	// SAFETY: the host hook returns a pointer into the host table, whose entries never move or get freed.
	let entry = unsafe { (hooks.get)(TypeRef::UTF8.0).as_ref() }.unwrap();
	assert_eq!(entry, &TypeEntry::Spec(TypeSpec::bare(ValueType::Utf8)));
	let bytes = to_allocvec(&TypeEntry::Spec(TypeSpec::bare(ValueType::Utf8))).unwrap();
	assert_eq!((hooks.intern)(bytes.as_ptr(), bytes.len()), TypeRef::UTF8.0);
	assert_eq!(IDS, ValueType::DictionaryId(TypeRef::UTF8));
	assert_ne!(TypeRef::bare(ValueType::Int64), TypeRef::UTF8);
}
