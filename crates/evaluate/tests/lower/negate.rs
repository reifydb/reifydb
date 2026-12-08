// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_core::{
	expression::{Expression, compound::PrefixOperator},
	value::column::{factory, nulls::with_nulls},
};
use reifydb_value::value::value_type::{ValueType, field::from_field};

use crate::{
	common::{Env, Recorded, batch, column, frag, none, prefix, rows, strings},
	compare::{nullable_column, samples},
};

fn minus(inner: Expression) -> Expression {
	prefix(PrefixOperator::Minus(frag("-")), inner)
}

#[test]
fn every_signed_and_float_type_negates_like_the_old_path() {
	// Any type whose field, values or error differ is a query that changes under the new path.
	let mut recorded = Recorded::load("every_signed_and_float_type_negates_like_the_old_path");
	let env = Env::new();
	let signed = |value_type: ValueType| {
		matches!(
			value_type,
			ValueType::Int8
				| ValueType::Int16 | ValueType::Int32
				| ValueType::Int64 | ValueType::Int128
				| ValueType::Float32 | ValueType::Float64
				| ValueType::Decimal { .. }
		)
	};

	for sample in samples().into_iter().filter(|(value, _)| signed(value.get_type())) {
		let input = batch(vec![nullable_column("a", sample.clone())]);
		let lowered = env.lowered(&minus(column("a")), input.clone());
		let old = recorded.old(&env, &minus(column("a")), input);
		assert!(old.is_ok(), "{:?}: {old:?}", sample.0.get_type());
		assert_eq!(lowered, old, "{:?}", sample.0.get_type());
	}
}

#[test]
fn an_unsigned_column_negates_into_the_signed_type_of_its_width() {
	// The old path answers -uint8 as int8, so a lowered field that keeps the unsigned type changes every consumer.
	let mut recorded = Recorded::load("an_unsigned_column_negates_into_the_signed_type_of_its_width");
	let env = Env::new();
	let widths = [
		(ValueType::Uint8, ValueType::Int8),
		(ValueType::Uint16, ValueType::Int16),
		(ValueType::Uint32, ValueType::Int32),
		(ValueType::Uint64, ValueType::Int64),
		(ValueType::Uint128, ValueType::Int128),
	];

	for (unsigned, signed) in widths {
		let sample = samples().into_iter().find(|(value, _)| value.get_type() == unsigned).unwrap();
		let input = batch(vec![nullable_column("a", sample)]);
		let lowered = env.lowered(&minus(column("a")), input.clone()).unwrap();
		let old = recorded.old(&env, &minus(column("a")), input).unwrap();
		assert_eq!(lowered, old, "{unsigned:?}");
		let declared =
			from_field(&lowered.0).unwrap().value_type.map(|value_type| value_type.inner_type().clone());
		assert_eq!(declared, Some(signed), "{unsigned:?}");
	}
}

#[test]
fn negating_the_smallest_signed_value_errors_with_the_prefix_fragment() {
	// Negation must never wrap, otherwise -int8::MIN silently stays negative.
	let mut recorded = Recorded::inline(&["NUMBER_002 \"-a\" number out of range [\"valid range: -128 to 127\"]"]);
	let env = Env::new();
	let input = batch(vec![factory::int8("a", [i8::MIN])]);

	let lowered = env.lowered(&minus(column("a")), input.clone());
	let old = recorded.old(&env, &minus(column("a")), input);

	assert!(old.is_err(), "{old:?}");
	assert_eq!(lowered, old);
}

#[test]
fn an_unsigned_value_beyond_the_signed_range_errors_like_the_old_path() {
	// A uint8 of 200 has no int8 negation, so it must error rather than wrap into the signed range.
	let mut recorded = Recorded::inline(&["NUMBER_002 \"-a\" number out of range [\"valid range: -128 to 127\"]"]);
	let env = Env::new();
	let input = batch(vec![factory::uint8("a", [200u8])]);

	let lowered = env.lowered(&minus(column("a")), input.clone());
	let old = recorded.old(&env, &minus(column("a")), input);

	assert!(old.is_err(), "{old:?}");
	assert_eq!(lowered, old);
}

#[test]
fn none_rows_stay_none_and_an_untyped_none_passes_through() {
	// A none must stay none per row, and a bare none must not turn into a typed zero.
	let mut recorded = Recorded::inline(&[
		"Field { name: \"-a\", data_type: Int32, nullable: true } [\"-1\", \"none\", \"3\"]",
		"Field { name: \"-none\", data_type: Null, nullable: true } [\"none\", \"none\"]",
	]);
	let env = Env::new();
	let input = batch(vec![masked(factory::int32("a", [1, 0, -3]), vec![true, false, true])]);

	let lowered = env.lowered(&minus(column("a")), input.clone()).unwrap();
	let old = recorded.old(&env, &minus(column("a")), input).unwrap();
	assert_eq!(lowered, old);
	assert_eq!(strings(&lowered), vec!["-1", "none", "3"]);

	let lowered = env.lowered(&minus(none()), rows(2));
	let old = recorded.old(&env, &minus(none()), rows(2));
	assert_eq!(lowered, old);
}

#[test]
fn a_text_operand_errors_like_the_old_path() {
	// Text has no negation, so the error must match the old path instead of a DataFusion type error.
	let mut recorded = Recorded::inline(&[
		"ENG_001 \"\" Frame processing error: Cannot apply arithmetic prefix operator to text []",
	]);
	let env = Env::new();
	let input = batch(vec![factory::utf8("a", ["x"])]);

	let lowered = env.lowered(&minus(column("a")), input.clone());
	let old = recorded.old(&env, &minus(column("a")), input);

	assert!(old.is_err(), "{old:?}");
	assert_eq!(lowered, old);
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
