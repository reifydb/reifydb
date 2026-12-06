// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShapeField};
use reifydb_value::value::value_type::ValueType;

use super::*;

fn shape(fields: &[(&str, ValueType)]) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		fields.iter().map(|(n, t)| RowShapeField::unconstrained(*n, t.clone())).collect(),
	)
}

fn content(values: &[(&str, Value)]) -> RowContent {
	RowContent::from_pairs(values.iter().map(|(n, v)| ((*n).to_string(), v.clone())))
}

#[test]
fn sequential_returns_passed_in_id() {
	let s = KeyStrategy::Sequential;
	let c = content(&[]);
	assert_eq!(s.derive(&c, 42), RowNumber(42));
}

#[test]
fn hash_of_collides_on_matching_keys() {
	let s = KeyStrategy::hash_of(["base", "quote"]);
	let c1 = content(&[("base", Value::utf8("SOL")), ("quote", Value::utf8("USDC"))]);
	let c2 = content(&[("base", Value::utf8("SOL")), ("quote", Value::utf8("USDC"))]);

	let c3 = content(&[
		("base", Value::utf8("SOL")),
		("quote", Value::utf8("USDC")),
		("slot", Value::uint64(99u64)),
	]);

	assert_eq!(s.derive(&c1, 0), s.derive(&c2, 0));
	assert_eq!(s.derive(&c1, 0), s.derive(&c3, 0));
}

#[test]
fn hash_of_distinguishes_different_keys() {
	let s = KeyStrategy::hash_of(["base"]);
	let a = content(&[("base", Value::utf8("SOL"))]);
	let b = content(&[("base", Value::utf8("USDC"))]);
	assert_ne!(s.derive(&a, 0), s.derive(&b, 0));
}

#[test]
fn hash_of_never_yields_zero() {
	let s = KeyStrategy::hash_of(["x"]);
	for i in 0..256u64 {
		let c = content(&[("x", Value::uint64(i))]);
		assert_ne!(s.derive(&c, 0), RowNumber(0));
	}
}

#[test]
fn custom_strategy_passes_through() {
	let s = KeyStrategy::custom(["slot"], |content| {
		let v = content.u64("slot").unwrap_or(0);
		RowNumber(v * 10)
	});
	let c = content(&[("slot", Value::uint64(7u64))]);
	assert_eq!(s.derive(&c, 0), RowNumber(70));
}

#[test]
fn schema_validate_catches_missing_output_key_columns() {
	let schema = ChaosSchema {
		input_shape: shape(&[("a", ValueType::Int64)]),
		output_shape: shape(&[("a", ValueType::Int64), ("b", ValueType::Int64)]),
		key_strategy: KeyStrategy::Sequential,
		output_key_columns: vec!["a".into(), "missing".into()],
		time_column: None,
	};
	let bad = schema.validate().expect_err("should reject typo'd column");
	assert_eq!(bad, "missing", "validate must return the first offending column name verbatim");
}

#[test]
fn schema_validate_accepts_well_formed() {
	let schema = ChaosSchema {
		input_shape: shape(&[("a", ValueType::Int64)]),
		output_shape: shape(&[("a", ValueType::Int64), ("b", ValueType::Int64)]),
		key_strategy: KeyStrategy::Sequential,
		output_key_columns: vec!["a".into(), "b".into()],
		time_column: None,
	};
	assert!(schema.validate().is_ok());
}
