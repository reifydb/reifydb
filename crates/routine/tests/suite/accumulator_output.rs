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
		value_type::{ValueType, field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
	},
};

fn optional(value_type: ValueType) -> TypeSpec {
	TypeSpec::optional(value_type)
}

fn bare(value_type: ValueType) -> TypeSpec {
	TypeSpec::bare(value_type)
}

fn decimal(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn output(function: &dyn Function, input: FieldType, literals: &[LiteralArgument]) -> TypeSpec {
	let field = function
		.accumulator_output(&Fragment::internal(function.info().name.as_str()), &input, literals)
		.expect("the output type must be known at compile");
	TypeSpec {
		value_type: field.value_type,
		optional: field.optional,
	}
}

fn plain(spec: TypeSpec) -> FieldType {
	FieldType {
		optional: spec.optional,
		..FieldType::from(spec.value_type)
	}
}

fn untyped() -> FieldType {
	FieldType::optional_any()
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
	assert_eq!(output(&Count::new(), plain(bare(ValueType::Utf8)), &[]), bare(ValueType::Int64));
	assert_eq!(output(&Count::new(), plain(optional(ValueType::Int32)), &[]), bare(ValueType::Int64));
	assert_eq!(output(&Count::new(), untyped(), &[]), bare(ValueType::Int64));
}

#[test]
fn sum_widens_integers_keeps_the_decimal_scale_and_follows_the_input_option() {
	// Catches a sum scale taken from values, a missing integer widening, or a lost optional wrap.
	assert_eq!(output(&Sum::new(), plain(bare(ValueType::Int32)), &[]), bare(ValueType::Int64));
	assert_eq!(output(&Sum::new(), plain(bare(decimal(10, 2))), &[]), bare(decimal(Precision::MAX.value(), 2)));
	assert_eq!(output(&Sum::new(), plain(optional(ValueType::Int32)), &[]), optional(ValueType::Int64));
	assert_eq!(output(&Sum::new(), untyped(), &[]), optional(ValueType::Any));
}

#[test]
fn minimum_and_maximum_keep_the_input_type_and_follow_the_input_option() {
	// Catches min or max typed non-optional over an optional input, where an all-none group yields none.
	for function in [&Min::new() as &dyn Function, &Max::new()] {
		assert_eq!(output(function, plain(bare(ValueType::Int16)), &[]), bare(ValueType::Int16));
		assert_eq!(output(function, plain(optional(ValueType::Int16)), &[]), optional(ValueType::Int16));
		assert_eq!(output(function, untyped(), &[]), optional(ValueType::Any));
	}
}

#[test]
fn avg_types_floats_as_floats_and_everything_else_as_a_wide_decimal() {
	// Catches avg of an integer typed as an integer, or of a float typed as a decimal.
	assert_eq!(output(&Avg::new(), plain(bare(ValueType::Float64)), &[]), bare(ValueType::Float64));
	assert!(
		matches!(
			output(&Avg::new(), plain(bare(ValueType::Int32)), &[]),
			TypeSpec {
				value_type: ValueType::Decimal { .. },
				optional: false
			}
		),
		"the average of integers must be a decimal"
	);
	assert_eq!(output(&Avg::new(), plain(optional(ValueType::Float32)), &[]), optional(ValueType::Float32));
	assert!(
		matches!(
			output(&Avg::new(), untyped(), &[]),
			TypeSpec {
				value_type: ValueType::Decimal { .. },
				optional: true
			}
		),
		"the average of an untyped input must be an optional decimal"
	);
}

#[test]
fn digest_types_from_the_input_and_the_accuracy_literal() {
	// Catches digest typed Any at compile, which loses the Digest type percentile reads.
	let digest = ValueType::digest;
	let digest_type = output(&StatsDigest::new(), plain(bare(ValueType::Float64)), &[accuracy("0.01")]);
	let TypeSpec {
		value_type: ValueType::Digest {
			inner,
			accuracy: ppm,
		},
		optional: false,
	} = digest_type
	else {
		panic!("a float input with an accuracy literal must give a digest, got {digest_type:?}");
	};
	assert_eq!(inner, Some(ScalarType::Float64));
	assert_eq!(
		output(&StatsDigest::new(), plain(optional(ValueType::Int32)), &[accuracy("0.01")]),
		optional(digest(ScalarType::Int32, ppm))
	);
	assert_eq!(
		output(&StatsDigest::new(), untyped(), &[accuracy("0.01")]),
		optional(ValueType::Digest {
			inner: None,
			accuracy: ppm,
		})
	);
	assert_eq!(
		output(&StatsDigest::new(), plain(bare(digest(ScalarType::Int64, ppm))), &[]),
		bare(digest(ScalarType::Int64, ppm)),
		"a digest input keeps its digest type"
	);
	let missing = StatsDigest::new()
		.accumulator_output(&Fragment::internal("stats::digest"), &plain(bare(ValueType::Int32)), &[])
		.expect_err("no accuracy and no digest input has no digest type");
	assert!(format!("{missing:?}").contains("AGGREGATE_014"), "the accuracy is named as missing: {missing:?}");
}
