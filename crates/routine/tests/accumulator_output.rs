// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine::function::{
	math::{avg::Avg, count::Count, max::Max, min::Min, sum::Sum},
	stats::digest::StatsDigest,
};
use reifydb_routine_abi::{Function, LiteralArgument, LiteralKind};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::{precision::Precision, scale::Scale},
		value_type::{ValueType, field::FieldType},
	},
};

fn optional(value_type: ValueType) -> ValueType {
	ValueType::Option(Box::new(value_type))
}

fn decimal(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn output(function: &dyn Function, input: FieldType, literals: &[LiteralArgument]) -> Option<ValueType> {
	function.accumulator_output(&input, literals).expect("the output type must be known at compile").value_type
}

fn plain(value_type: ValueType) -> FieldType {
	FieldType::from(value_type)
}

fn untyped() -> FieldType {
	FieldType::default()
}

fn accuracy(text: &str) -> LiteralArgument {
	LiteralArgument {
		kind: LiteralKind::Number,
		fragment: Fragment::internal(text),
	}
}

#[test]
fn count_is_int64_and_never_optional() {
	// Catches count wrapped as optional, which would type an always-defined count column as holding nones.
	assert_eq!(output(&Count::new(), plain(ValueType::Utf8), &[]), Some(ValueType::Int64));
	assert_eq!(output(&Count::new(), plain(optional(ValueType::Int32)), &[]), Some(ValueType::Int64));
	assert_eq!(output(&Count::new(), untyped(), &[]), Some(ValueType::Int64));
}

#[test]
fn sum_widens_integers_keeps_the_decimal_scale_and_follows_the_input_option() {
	// Catches a sum scale taken from values, a missing integer widening, or a lost optional wrap.
	assert_eq!(output(&Sum::new(), plain(ValueType::Int32), &[]), Some(ValueType::Int64));
	assert_eq!(output(&Sum::new(), plain(decimal(10, 2)), &[]), Some(decimal(Precision::MAX.value(), 2)));
	assert_eq!(output(&Sum::new(), plain(optional(ValueType::Int32)), &[]), Some(optional(ValueType::Int64)));
	assert_eq!(output(&Sum::new(), untyped(), &[]), Some(optional(ValueType::Int128)));
}

#[test]
fn min_and_max_keep_the_input_type_and_follow_the_input_option() {
	// Catches min or max typed non-optional over an optional input, where an all-none group yields none.
	for function in [&Min::new() as &dyn Function, &Max::new()] {
		assert_eq!(output(function, plain(ValueType::Int16), &[]), Some(ValueType::Int16));
		assert_eq!(output(function, plain(optional(ValueType::Int16)), &[]), Some(optional(ValueType::Int16)));
		assert_eq!(output(function, untyped(), &[]), Some(optional(ValueType::Float64)));
	}
}

#[test]
fn avg_types_floats_as_floats_and_everything_else_as_a_wide_decimal() {
	// Catches avg of an integer typed as an integer, or of a float typed as a decimal.
	assert_eq!(output(&Avg::new(), plain(ValueType::Float64), &[]), Some(ValueType::Float64));
	assert!(
		matches!(output(&Avg::new(), plain(ValueType::Int32), &[]), Some(ValueType::Decimal { .. })),
		"the average of integers must be a decimal"
	);
	assert_eq!(output(&Avg::new(), plain(optional(ValueType::Float32)), &[]), Some(optional(ValueType::Float32)));
	assert!(
		matches!(output(&Avg::new(), untyped(), &[]), Some(ValueType::Option(inner)) if matches!(*inner, ValueType::Decimal { .. })),
		"the average of an untyped input must be an optional decimal"
	);
}

#[test]
fn digest_types_from_the_input_and_the_accuracy_literal() {
	// Catches digest typed Any at compile, which loses the Digest type percentile reads.
	let digest = |inner: ValueType, accuracy: u32| ValueType::Digest {
		inner: Box::new(inner),
		accuracy,
	};
	let digest_type = output(&StatsDigest::new(), plain(ValueType::Float64), &[accuracy("0.01")]);
	let Some(ValueType::Digest {
		inner,
		accuracy: ppm,
	}) = digest_type
	else {
		panic!("a float input with an accuracy literal must give a digest, got {digest_type:?}");
	};
	assert_eq!(*inner, ValueType::Float64);
	assert_eq!(
		output(&StatsDigest::new(), plain(optional(ValueType::Int32)), &[accuracy("0.01")]),
		Some(optional(digest(ValueType::Int32, ppm)))
	);
	assert_eq!(
		output(&StatsDigest::new(), untyped(), &[accuracy("0.01")]),
		Some(optional(digest(ValueType::Float64, ppm)))
	);
	assert_eq!(
		output(&StatsDigest::new(), plain(digest(ValueType::Int64, ppm)), &[]),
		Some(digest(ValueType::Int64, ppm)),
		"a digest input keeps its digest type"
	);
	assert_eq!(
		output(&StatsDigest::new(), plain(ValueType::Int32), &[]),
		None,
		"no accuracy and no digest input answers an untyped none, as finalize does"
	);
}
