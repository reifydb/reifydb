// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::{lines_of, rules};

#[test]
fn an_impl_trait_return_breaks_g4_at_any_depth() {
	// Wrapping must never hide the unnamed type, otherwise Option or Box becomes the way around the rule.
	assert_eq!(rules("fn live_rows() -> impl Iterator<Item = u8> {}"), ["G4"]);
	assert_eq!(rules("fn live_rows() -> Option<impl Iterator<Item = u8>> {}"), ["G4"]);
	assert_eq!(rules("fn live_rows() -> Box<impl Scan> {}"), ["G4"]);
}

#[test]
fn a_boxed_closure_return_breaks_g4() {
	// Without the dyn half, boxing a flagged impl Fn would pass while still returning a closure.
	assert_eq!(rules("fn hold() -> Box<dyn FnOnce() + Send> {}"), ["G4"]);
	assert_eq!(rules("fn hook() -> Arc<dyn Fn() + Send + Sync> {}"), ["G4"]);
	assert_eq!(rules("fn fold() -> Result<Box<dyn FnMut(u8) -> u8>, ScanError> {}"), ["G4"]);
	assert_eq!(rules("fn hold() -> Box<dyn Send + FnOnce()> {}"), ["G4"]);
}

#[test]
fn a_named_return_type_passes_g4() {
	// Only closures and impl Trait are unnamed; a named trait object or a fn pointer must never be flagged.
	assert!(rules("fn store() -> Box<dyn RowStore> {}").is_empty());
	assert!(rules("fn filter() -> fn(&Row) -> bool {}").is_empty());
	assert!(rules("fn live_rows() -> LiveRows {}").is_empty());
	assert!(rules("fn close() {}").is_empty());
}

#[test]
fn a_trait_owns_its_return_type_and_its_impls_are_not_flagged_again() {
	// Flagging the impl copies would report a breach no implementor can fix.
	assert_eq!(rules("trait Scan { fn rows(&self) -> impl Iterator<Item = u8>; }"), ["G4"]);
	assert!(rules("impl Scan for Store { fn rows(&self) -> impl Iterator<Item = u8> {} }").is_empty());
}

#[test]
fn an_impl_trait_argument_is_not_a_g4_breach() {
	// G4 must read the return type only, otherwise one argument is reported under two rules.
	assert_eq!(rules("fn emit(sink: &impl Sink) {}"), ["G1"]);
}

#[test]
fn an_alias_of_a_std_iterator_adaptor_breaks_g4() {
	// An alias must never become the way to give an adaptor chain a name without a struct.
	let free = "use std::iter::Filter;\ntype LiveRows<'rows> = Filter<Iter<'rows, Row>, fn(&&Row) -> bool>;\n";
	assert_eq!(lines_of("source.rs", free, "G4"), [2]);
	let written = "type Rows = core::iter::Rev<Iter<'static, u8>>;\n";
	assert_eq!(lines_of("source.rs", written, "G4"), [1]);
	let renamed = "use std::iter::Map as Mapped;\ntype Rows = Option<Mapped<Iter, fn(u8) -> u8>>;\n";
	assert_eq!(lines_of("source.rs", renamed, "G4"), [2]);
}

#[test]
fn an_adaptor_alias_in_an_impl_breaks_g4() {
	// A trait impl's associated type is the caller's return type, so it must be checked like a free alias.
	let text = "use std::{iter::{Map, Rev}, slice::Iter};\nimpl IntoIterator for Rows {\n\ttype Item = u8;\n\ttype IntoIter = Rev<Map<Iter<'static, u8>, fn(&u8) -> u8>>;\n}\n";
	assert_eq!(lines_of("source.rs", text, "G4"), [4]);
}

#[test]
fn an_alias_without_a_std_adaptor_passes_g4() {
	// Only a std adaptor is an unnamed chain; any other alias must never be flagged.
	let boxed = "type Hook = Box<dyn Fn(&Row) + Send>;\n";
	assert!(lines_of("source.rs", boxed, "G4").is_empty());
	let named = "use std::vec;\nimpl IntoIterator for Rows {\n\ttype Item = u8;\n\ttype IntoIter = vec::IntoIter<u8>;\n}\n";
	assert!(lines_of("source.rs", named, "G4").is_empty());
	let own = "use crate::util::flat_map::FlatMap;\ntype Index = FlatMap<Key, Row>;\n";
	assert!(lines_of("source.rs", own, "G4").is_empty());
	let unimported = "type Index = Map<Key, Row>;\n";
	assert!(lines_of("source.rs", unimported, "G4").is_empty());
}
