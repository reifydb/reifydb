// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::rules;

#[test]
fn an_inline_bound_breaks_g1_on_every_kind_of_item() {
	// The guide names functions, structs, enums, traits and impl blocks, so none may be left unchecked.
	assert_eq!(rules("fn flush<S: Store>(store: &S) {}"), ["G1"]);
	assert_eq!(rules("struct Cache<S: Store> { store: S }"), ["G1"]);
	assert_eq!(rules("enum Slot<S: Store> { Full(S) }"), ["G1"]);
	assert_eq!(rules("trait Scan<S: Store> {}"), ["G1"]);
	assert_eq!(rules("impl<S: Store> Cache<S> {}"), ["G1"]);
	assert_eq!(rules("impl Cache { fn flush<S: Store>(&self, store: &S) {} }"), ["G1"]);
	assert_eq!(rules("fn size<T: ?Sized>(value: &T) {}"), ["G1"]);
}

#[test]
fn bounds_in_where_and_unbounded_generics_pass_g1() {
	// The one allowed spelling must never be flagged, otherwise the rule leaves no way to write a generic.
	assert!(rules("fn flush<S>(store: &S) where S: Store {}").is_empty());
	assert!(rules("struct Cache<S> where S: Store { store: S }").is_empty());
	assert!(rules("struct Cache<S = Memory> { store: S }").is_empty());
	assert!(rules("fn first<T>(values: &[T]) {}").is_empty());
}

#[test]
fn what_is_not_a_bound_on_a_generic_type_passes_g1() {
	// Lifetimes stay inline by the guide, and a const type, a supertrait or an associated type is no generic bound.
	assert!(rules("fn first<'rows>(rows: &'rows [Row]) {}").is_empty());
	assert!(rules("fn first<'long: 'short, 'short>(long: &'long Row, short: &'short Row) {}").is_empty());
	assert!(rules("struct Block<const SIZE: usize> { bytes: [u8; SIZE] }").is_empty());
	assert!(rules("trait Store: Send { type Item: Clone; }").is_empty());
}

#[test]
fn an_impl_trait_argument_breaks_g1_at_any_depth() {
	// Wrapping must never hide the unnamed generic, otherwise a reference or Option is the way around the rule.
	assert_eq!(rules("fn emit(sink: impl Sink) {}"), ["G1"]);
	assert_eq!(rules("fn emit(sink: &mut impl Sink) {}"), ["G1"]);
	assert_eq!(rules("fn emit(sink: Option<impl Sink>) {}"), ["G1"]);
	assert_eq!(rules("impl Cache { fn emit(&self, sinks: &[impl Sink]) {} }"), ["G1"]);
	assert_eq!(rules("trait Emit { fn emit(&self, sink: &impl Sink); }"), ["G1"]);
}

#[test]
fn an_impl_trait_return_is_not_a_g1_breach() {
	// G1 must read the arguments only, otherwise one return type is reported under two rules.
	assert_eq!(rules("fn rows() -> impl Iterator<Item = u8> {}"), ["G4"]);
}

#[test]
fn a_trait_impl_method_is_held_to_the_part_its_implementor_owns() {
	// The trait fixes an impl Trait argument, so flagging it reports a breach nobody can fix; bounds stay fixable.
	assert!(rules("impl Emit for Walker { fn emit(&mut self, sink: &impl Sink) {} }").is_empty());
	assert_eq!(rules("impl Visitor for Walker { fn walk<N: Node>(&mut self, node: &N) {} }"), ["G1"]);
	assert_eq!(rules("impl<S: Store> Visitor for Walker<S> {}"), ["G1"]);
}

#[test]
fn the_trait_exemption_ends_at_the_method_signature_and_at_the_impl_block() {
	// Otherwise a trait impl becomes a hiding place for every function written inside or after it.
	assert_eq!(rules("impl Emit for Walker { fn emit(&mut self) { fn inner(sink: &impl Sink) {} } }"), ["G1"]);
	assert_eq!(
		rules(
			"impl Emit for Walker { fn emit(&mut self) {} } impl Walker { fn put(&self, sink: &impl Sink) {} }"
		),
		["G1"]
	);
}

#[test]
fn every_offending_generic_and_argument_is_reported() {
	// One breach per function would hide how many spellings the sweep has to move.
	assert_eq!(rules("fn flush<S: Store, C: Clock>(store: &S, clock: &C) {}"), ["G1", "G1"]);
	assert_eq!(rules("fn flush<S: Store>(store: &S, clock: &impl Clock, sink: impl Sink) {}"), ["G1", "G1", "G1"]);
}

#[test]
fn a_trait_impl_nested_in_a_method_does_not_exempt_the_methods_after_it() {
	// The outer owner must be restored after a nested impl, otherwise the rest of the outer block goes unchecked.
	let text = "impl Walker { fn open(&self) { impl Emit for Walker {} } fn put(&self, sink: &impl Sink) {} }";
	assert_eq!(rules(text), ["G1"]);
}
