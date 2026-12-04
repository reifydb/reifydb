// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::tests::{lines_of, rules};

fn lines(text: &str) -> Vec<usize> {
	lines_of("source.rs", text, "I4")
}

#[test]
fn a_qualified_variant_in_any_pattern_shape_breaks_i4() {
	// Every pattern shape must be read, otherwise a tuple or struct variant becomes the way around the rule.
	assert_eq!(lines("fn f(kind: Kind) { match kind { Kind::Timer => {} _ => {} } }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { match kind { Kind::Timer(at) => {} _ => {} } }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { match kind { Kind::Timer { at } => {} _ => {} } }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { match kind { Plain | Kind::Timer => {} } }"), [1]);
	assert_eq!(lines("fn f(pair: (u8, Kind)) { match pair { (_, Kind::Timer) => {} _ => {} } }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { match kind { crate::row::Kind::Timer => {} _ => {} } }"), [1]);
}

#[test]
fn if_let_while_let_and_let_else_are_patterns_too() {
	// A one-arm test must read like a match arm, otherwise one file holds two forms of the same test.
	assert_eq!(lines("fn f(kind: Kind) { if let Kind::Timer = kind {} }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { while let Kind::Timer = kind {} }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { let Kind::Timer(at) = kind else { return }; }"), [1]);
}

#[test]
fn self_and_foreign_enums_are_not_exempt() {
	// Self and std enums must be flagged, otherwise the rule silently shrinks to the enums tidy happens to own.
	assert_eq!(lines("impl Kind { fn f(self) { match self { Self::Timer => {} _ => {} } } }"), [1]);
	assert_eq!(lines("fn f(order: Ordering) { match order { Ordering::Less => {} _ => {} } }"), [1]);
	assert_eq!(lines("fn f(kind: Kind) { match kind { Kind::Timer => {} Kind::Plain => {} } }"), [1, 1]);
}

#[test]
fn bare_variants_constants_and_bindings_pass_i4() {
	// A constant, a binding or a prelude variant is not a qualified variant and must never be flagged.
	assert!(lines("fn f(kind: Kind) { match kind { Timer => {} Plain => {} } }").is_empty());
	assert!(lines("fn f(row: Option<u8>) { match row { Some(at) => {} None => {} } }").is_empty());
	assert!(lines("fn f(count: u8) { match count { u8::MAX => {} _ => {} } }").is_empty());
	assert!(lines("impl Batch { fn f(&self, count: u8) { match count { Self::LIMIT => {} _ => {} } } }").is_empty());
	assert!(lines("fn f(row: Row) { let row::Row { at } = row; }").is_empty());
}

#[test]
fn a_qualified_variant_outside_a_pattern_passes_i4() {
	// Outside a pattern the type must stay, so a qualified expression is the required form, not a breach.
	assert!(lines("fn f() -> Kind { Kind::Timer }").is_empty());
	assert!(lines("fn f() -> Kind { Kind::Timer { at: 0 } }").is_empty());
	assert!(lines("fn f(rows: Vec<u8>) { let kinds = rows.iter().map(Kind::Timer); }").is_empty());
}

#[test]
fn a_type_annotation_in_a_pattern_is_not_read_as_a_variant() {
	// An associated type in a let annotation shares the variant shape and must never be reported as one.
	assert!(lines("fn f(&self) { let item: Self::Item = self.next(); }").is_empty());
	assert!(lines("fn f() { let close = |item: Self::Item| item; }").is_empty());
}

#[test]
fn an_imported_variant_written_bare_outside_a_pattern_breaks_i4() {
	// Without this half, importing variants bare would let them lose their type everywhere.
	let text = "use crate::row::Kind::{Plain, Timer};\nfn f() -> Kind {\n\tTimer\n}\n";
	assert_eq!(lines(text), [3]);
	let renamed = "use crate::row::Kind::Timer as Clock;\nfn f() -> Kind {\n\tClock\n}\n";
	assert_eq!(lines(renamed), [3]);
	let called = "use crate::row::Kind::Timer;\nfn f() -> Kind {\n\tTimer(0)\n}\n";
	assert_eq!(lines(called), [3]);
	let built = "use crate::row::Kind::Timer;\nfn f() -> Kind {\n\tTimer { at: 0 }\n}\n";
	assert_eq!(lines(built), [3]);
}

#[test]
fn an_imported_variant_written_bare_in_a_pattern_passes_i4() {
	// The import exists for the pattern, so its bare use there is the required form.
	let text = "use crate::row::Kind::{Plain, Timer};\nfn f(kind: Kind) { match kind { Timer => {} Plain => {} } }";
	assert!(lines(text).is_empty());
	let let_else = "use crate::row::Kind::Timer;\nfn f(kind: Kind) { let Timer(at) = kind else { return }; }";
	assert!(lines(let_else).is_empty());
}

#[test]
fn a_module_or_function_import_is_not_a_variant_import() {
	// Only a name under a type-cased owner is a variant, otherwise every imported function becomes a breach.
	assert!(lines("use crate::row::read;\nfn f() { read(); }").is_empty());
	assert!(lines("use crate::row::Row;\nfn f() -> Row { Row::new() }").is_empty());
	assert!(lines("use crate::row::Kind::*;\nfn f() -> Kind { Timer }").is_empty());
}

#[test]
fn a_variant_name_shared_by_two_owners_stays_qualified() {
	// Two owners of one name cannot both be imported bare, so flagging them reports a breach nobody can fix.
	let text = "fn f(pair: (Value, Type)) { match pair { (Value::Int4(n), Type::Int4) => {} _ => {} } }";
	assert!(lines(text).is_empty());
	let one_side = "fn f(kind: Kind) -> Type { match kind { Kind::Int4 => {} _ => {} }; Type::Int4 }";
	assert!(lines(one_side).is_empty());
}

#[test]
fn a_variant_named_like_a_type_in_the_file_stays_qualified() {
	// A variant import clashes with a same-named type, so flagging it reports a breach that cannot compile bare.
	let imported = "use syn::{Expr, Stmt};\nfn f(stmt: Stmt) { match stmt { Stmt::Expr(expr, _) => {} _ => {} } }";
	assert!(lines(imported).is_empty());
	let typed = "fn f(stmt: Stmt) -> syn::Expr { match stmt { Stmt::Expr(expr, _) => expr, _ => todo!() } }";
	assert!(lines(typed).is_empty());
}

#[test]
fn an_associated_type_does_not_exempt_a_variant() {
	// An associated type is not a name in the file, otherwise every Error variant escapes through T::Error.
	assert_eq!(lines("fn f<T: Scan>(kind: Kind) -> T::Error { match kind { Kind::Error => {} _ => {} } }"), [1]);
}

#[test]
fn self_counts_as_its_impl_type_when_owners_are_compared() {
	// Self and its own type name are one owner, otherwise a self match would look like a clash and pass.
	let text = "impl Kind { fn f(self) -> Kind { match self { Self::Timer => {} _ => {} }; Kind::Timer } }";
	assert_eq!(lines(text), [1]);
}

#[test]
fn i4_reports_alongside_other_rules() {
	// The rule must register in the file pass, otherwise its Bad block passes the guide test unflagged.
	assert!(rules("fn f(kind: Kind) { match kind { Kind::Timer => {} _ => {} } }").contains(&"I4"));
}
