// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::{
	catalog::property::{ColumnPropertyKind, ColumnSaturationStrategy},
	evaluate::TargetColumn,
};
use reifydb_value::value::{
	Value,
	constraint::{Constraint, bytes::FieldBytes},
	value_type::ValueType,
};

use crate::lower::{
	common::{
		Env, Recorded, batch, bool, cast, cast_constrained, col, column, evaluate, masked, none, rows, strings,
		text,
	},
	compare::{nullable_column, samples},
};

#[test]
fn a_cast_lowers_to_the_field_and_array_of_the_old_path() {
	// Any source and target pair where the field, the values or the error differ is a map column that changes.
	let mut recorded = Recorded::load("a_cast_lowers_to_the_field_and_array_of_the_old_path");
	let env = Env::new();
	let targets: Vec<ValueType> = samples().into_iter().map(|(first, _)| first.get_type()).collect();

	for (first, second) in samples() {
		let source = first.get_type();
		let plain = col("a", source.clone(), vec![first.clone(), first.clone()]);
		let nullable = nullable_column("a", (first, second));
		for input in [batch(vec![plain]), batch(vec![nullable])] {
			for to in &targets {
				let expression = cast(column("a"), to.clone());
				let lowered = env.lowered(&expression, input.clone());
				let old = recorded.old(&env, &expression, input.clone());
				assert_eq!(lowered, old, "cast {source:?} to {to:?}");
			}
		}
	}
}

#[test]
fn a_cast_of_a_constant_already_of_the_target_type_is_not_cast() {
	// The old path returns such a constant untouched, so casting it anyway could retype a none.
	let mut recorded = Recorded::inline(&[
		"\"none\" FieldType { value_type: None, bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"none\"]",
		"\"cast(true, type)\" FieldType { value_type: Some(Bool), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"true\", \"true\"]",
		"\"cast(none, type)\" FieldType { value_type: None, bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"none\", \"none\"]",
	]);
	let env = Env::new();
	let none_type = recorded.old(&env, &none(), rows(1)).unwrap().2[0].get_type();

	for expression in [cast(bool("true"), ValueType::Bool), cast(none(), none_type)] {
		let lowered = env.lowered(&expression, rows(2)).unwrap();
		let old = recorded.old(&env, &expression, rows(2)).unwrap();
		assert_eq!(lowered, old);
	}
}

#[test]
fn a_failed_cast_keeps_the_old_error_code_and_fragment() {
	// The cast error must point at the casted expression and keep its code, otherwise the diagnostic moves.
	let mut recorded = Recorded::inline(&["CAST_002 \"abc\" failed to cast to Int32 []"]);
	let env = Env::new();
	let expression = cast(text("abc"), ValueType::Int32);

	let lowered = env.lowered(&expression, rows(1)).unwrap_err();
	let old = recorded.old(&env, &expression, rows(1)).unwrap_err();

	assert!(lowered.code.starts_with("CAST_"), "{}", lowered.code);
	assert_eq!(lowered, old);
}

#[test]
fn a_cast_under_a_saturating_target_matches_the_old_path() {
	// The target column rides inside the lowered cast, so its none policy must still turn an overflow into none.
	let mut recorded = Recorded::inline(&[
		"\"cast(a, type)\" FieldType { value_type: Some(Option(Int8)), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"1\", \"none\"]",
	]);
	let env = Env::new();
	let expression = cast(column("a"), ValueType::Int8);
	let target = TargetColumn::Partial {
		source_name: None,
		column_name: None,
		column_type: ValueType::Int8,
		properties: vec![ColumnPropertyKind::Saturation(ColumnSaturationStrategy::None)],
	};
	let input = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(300)])]);
	let mut ctx = env.ctx();
	ctx.target = Some(target);

	let lowered = evaluate(&ctx, &input, &expression);
	let old = recorded.answer(evaluate(&ctx, &input, &expression));

	assert_eq!(lowered, old);
	assert_eq!(strings(&lowered.unwrap()), vec!["1", "none"]);
}

#[test]
fn a_cast_of_all_none_matches_the_old_path() {
	// An all-none input skips the kernel and answers a typed none, which the declared field must match.
	let mut recorded = Recorded::inline(&[
		"\"cast(a, type)\" FieldType { value_type: Some(Option(Utf8)), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"none\", \"none\", \"none\"]",
		"\"cast(a, type)\" FieldType { value_type: Some(Option(Int64)), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"none\", \"none\", \"none\"]",
		"\"cast(a, type)\" FieldType { value_type: Some(Option(Bool)), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"none\", \"none\", \"none\"]",
	]);
	let env = Env::new();
	let input = batch(vec![masked(col("a", ValueType::Int32, vec![Value::Int32(0); 3]), vec![false; 3])]);

	for to in [ValueType::Utf8, ValueType::Int64, ValueType::Bool] {
		let expression = cast(column("a"), to.clone());
		let lowered = env.lowered(&expression, input.clone());
		let old = recorded.old(&env, &expression, input.clone());
		assert!(old.is_ok(), "{to:?}: {old:?}");
		assert_eq!(lowered, old, "{to:?}");
	}
}

#[test]
fn a_cast_over_its_byte_limit_fails_like_the_old_path() {
	// Without the constraint check in the lowered cast, an over-long value passes where the old path fails.
	let mut recorded = Recorded::inline(&[
		"CONSTRAINT_001 \"a\" UTF8 value exceeds maximum byte length: 6 bytes (max: 4 bytes) []",
	]);
	let env = Env::new();
	let expression = cast_constrained(column("a"), ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(4)));
	let input = batch(vec![col(
		"a",
		ValueType::Utf8,
		vec![Value::Utf8("ab".to_string()), Value::Utf8("abcdef".to_string())],
	)]);

	let lowered = env.lowered(&expression, input.clone());
	let old = recorded.old(&env, &expression, input);

	assert!(old.is_err(), "{old:?}");
	assert_eq!(lowered, old);
}

#[test]
fn a_constrained_cast_of_a_constant_already_of_the_target_type_still_checks_its_limit() {
	// The same-type constant shortcut must never skip the constraint, otherwise the limit is silently lost.
	let mut recorded = Recorded::inline(&[
		"CONSTRAINT_001 \"abcdef\" UTF8 value exceeds maximum byte length: 6 bytes (max: 4 bytes) []",
	]);
	let env = Env::new();
	let expression = cast_constrained(text("abcdef"), ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(4)));

	let lowered = env.lowered(&expression, rows(1));
	let old = recorded.old(&env, &expression, rows(1));

	assert!(old.is_err(), "{old:?}");
	assert_eq!(lowered, old);
}
