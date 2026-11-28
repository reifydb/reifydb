// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::rules;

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
