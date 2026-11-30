// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn get_on_uninterned_returns_none_without_inserting() {
	let interner = DimInterner::new();
	assert_eq!(interner.get("never_seen"), None);
	assert!(interner.is_empty());
}

#[test]
fn intern_assigns_stable_indices() {
	let interner = DimInterner::new();
	let a = interner.intern("alpha");
	let b = interner.intern("beta");
	let a2 = interner.intern("alpha");
	assert_eq!(a, a2);
	assert_ne!(a, b);
	assert_ne!(a, DIM_UNSET);
	assert_ne!(b, DIM_UNSET);
}

#[test]
fn resolve_returns_original_string() {
	let interner = DimInterner::new();
	let idx = interner.intern("hello");
	assert_eq!(interner.resolve(idx).as_deref(), Some("hello"));
	assert_eq!(interner.resolve(DIM_UNSET), None);
	assert_eq!(interner.resolve(99999), None);
}
