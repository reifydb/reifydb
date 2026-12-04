// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::{lines_of, rules};

fn lines(text: &str) -> Vec<usize> {
	lines_of("source.rs", text, "I4")
}

#[test]
fn an_imported_variant_breaks_i4_in_every_import_shape() {
	// Every import shape must be caught, otherwise a rename or a glob becomes the way around the rule.
	assert_eq!(lines("use crate::row::Kind::Timer;"), [1]);
	assert_eq!(lines("use crate::row::Kind::{Plain, Timer};"), [1, 1]);
	assert_eq!(lines("use crate::row::Kind::Timer as Clock;"), [1]);
	assert_eq!(lines("use crate::row::Kind::*;"), [1]);
	assert_eq!(lines("use std::sync::atomic::{\n\tAtomicU64,\n\tOrdering::Relaxed,\n};"), [3]);
}

#[test]
fn importing_a_type_module_or_function_passes_i4() {
	// Only a name under a type-cased owner is a variant, otherwise every ordinary import becomes a breach.
	assert!(lines("use crate::row::{Kind, Row};").is_empty());
	assert!(lines("use std::sync::atomic::Ordering;").is_empty());
	assert!(lines("use crate::row::read;").is_empty());
	assert!(lines("use super::*;").is_empty());
	assert!(lines("use crate::row::{self, Kind};").is_empty());
}

#[test]
fn self_variant_breaks_i4_in_patterns_and_values() {
	// Self is a second spelling of the type name, so every place a variant can appear must flag it.
	assert_eq!(lines("impl Kind { fn f(self) { match self { Self::Timer => {} _ => {} } } }"), [1]);
	assert_eq!(lines("impl Kind { fn f(self) { match self { Self::Timer(at) => {} _ => {} } } }"), [1]);
	assert_eq!(lines("impl Kind { fn f(self) { match self { Self::Timer { at } => {} _ => {} } } }"), [1]);
	assert_eq!(lines("impl Kind { fn f(self) { let Self::Timer(at) = self else { return }; } }"), [1]);
	assert_eq!(lines("impl Kind { fn f() -> Self { Self::Plain } }"), [1]);
	assert_eq!(lines("impl Kind { fn f() -> Self { Self::Timer(0) } }"), [1]);
	assert_eq!(lines("impl Kind { fn f() -> Self { Self::Timer { at: 0 } } }"), [1]);
}

#[test]
fn self_as_a_type_a_constant_or_a_constructor_passes_i4() {
	// Self must stay legal where it names no variant, otherwise constants and constructors get flagged.
	assert!(lines("impl Batch { fn f(&self, count: u8) { match count { Self::LIMIT => {} _ => {} } } }").is_empty());
	assert!(lines("impl Batch { fn f() -> Self { Self::new() } }").is_empty());
	assert!(lines("impl Row { fn f(at: u8) -> Self { Self { at } } }").is_empty());
	assert!(lines("impl Scan for Store { fn f(&self) { let item: Self::Item = self.next(); } }").is_empty());
	assert!(lines("impl Scan for Store { fn f(&self) { let item = Self::Item::default(); } }").is_empty());
}

#[test]
fn a_typed_variant_and_the_prelude_variants_pass_i4() {
	// The required spelling must never be flagged, and the prelude variants are the one bare exception.
	assert!(lines("fn f(kind: Kind) { match kind { Kind::Timer => {} Kind::Plain => {} } }").is_empty());
	assert!(lines("fn f() -> Kind { Kind::Timer(0) }").is_empty());
	let prelude = "fn f(row: Option<u8>) -> Result<u8, Error> { match row { Some(at) => Ok(at), None => Err(Error::Gone) } }";
	assert!(lines(prelude).is_empty());
}

#[test]
fn i4_reports_alongside_other_rules() {
	// The rule must register in the file pass, otherwise its Bad block passes the guide test unflagged.
	assert!(rules("use crate::row::Kind::Timer;").contains(&"I4"));
}
