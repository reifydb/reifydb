// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		digest::Digest,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		uuid::Uuid4,
		value_type::{ValueType, scalar::ScalarType, type_spec::TypeSpec},
	},
};

fn query(rql: &str, params: Params) -> Vec<ResultSet> {
	let t = TestEngine::new();
	let r = t.inner().query_as(TestEngine::identity(), rql, params);
	if let Some(e) = r.error {
		panic!("query failed: {e:?}\nrql: {rql}")
	}
	r.result_sets
}

fn query_err(rql: &str, params: Params) -> Diagnostic {
	let t = TestEngine::new();
	let r = t.inner().query_as(TestEngine::identity(), rql, params);
	match r.error {
		Some(e) => e.diagnostic(),
		None => panic!("expected an error, got columns {:?}\nrql: {rql}", r.result_sets[0].layout),
	}
}

fn column(result_sets: &[ResultSet], name: &str) -> (TypeSpec, Vec<Value>) {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, value_type, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", result_sets[0].layout));
	(
		TypeSpec {
			value_type: value_type.value_type,
			optional: value_type.optional,
		},
		values,
	)
}

fn assert_values_between_none_rows_keep_type(first: Value, second: Value, expected: ValueType) {
	// Rows are value, none, value so a type lost on either value or on the none row shows up.
	let params = Params::from(HashMap::from([("a".to_string(), first.clone()), ("b".to_string(), second.clone())]));

	let result_sets = query("from [{ v: $a }, { v: none }, { v: $b }]", params);

	let (ty, values) = column(&result_sets, "v");
	let expected_type = TypeSpec::optional(expected.clone());
	assert_eq!(ty, expected_type);
	assert_eq!(values, vec![first, Value::none_of(expected), second]);
}

fn digest_of(values: &[f64]) -> Value {
	let mut digest = Digest::new(ScalarType::Float64, 10_000).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

#[test]
fn duration_literal_reads_back_as_a_duration_column() {
	// The inferred column must not fall back to the untyped none for a type outside the numeric and text set.
	let result_sets = query("from [{ d: duration::hours(25) }]", Params::None);

	let (ty, values) = column(&result_sets, "d");
	assert_eq!(ty, TypeSpec::bare(ValueType::Duration));
	assert_eq!(values, vec![Value::Duration(Duration::from_hours(25).unwrap())]);
}

#[test]
fn datetime_literal_reads_back_as_a_datetime_column() {
	// A temporal literal must keep its instant, not become none.
	let result_sets = query("from [{ ts: cast('2024-01-02T03:04:05Z', datetime) }]", Params::None);

	let (ty, values) = column(&result_sets, "ts");
	assert_eq!(ty, TypeSpec::bare(ValueType::DateTime));
	assert_eq!(values, vec![Value::DateTime(DateTime::new(2024, 1, 2, 3, 4, 5, 0).unwrap())]);
}

#[test]
fn leading_none_row_does_not_erase_a_later_duration() {
	// The first non-none row decides the type, so a leading none must not turn the column into the untyped none.
	let result_sets = query("from [{ d: none }, { d: duration::hours(1) }]", Params::None);

	let (ty, values) = column(&result_sets, "d");
	assert_eq!(ty, TypeSpec::optional(ValueType::Duration));
	assert_eq!(
		values,
		vec![Value::none_of(ValueType::Duration), Value::Duration(Duration::from_hours(1).unwrap())]
	);
}

#[test]
fn inline_duration_feeds_arithmetic_in_a_later_step() {
	// A dropped value would reach the map as none and the sum would silently be none too.
	let result_sets = query("from [{ d: duration::hours(1) }] map { w: d + duration::hours(1) }", Params::None);

	let (ty, values) = column(&result_sets, "w");
	assert_eq!(ty, TypeSpec::bare(ValueType::Duration));
	assert_eq!(values, vec![Value::Duration(Duration::from_hours(2).unwrap())]);
}

#[test]
fn duration_values_mixed_with_none_keep_their_type() {
	// Durations on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::Duration(Duration::from_minutes(90).unwrap()),
		Value::Duration(Duration::new(1, 2, 3).unwrap()),
		ValueType::Duration,
	);
}

#[test]
fn datetime_values_mixed_with_none_keep_their_type() {
	// Instants on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::DateTime(DateTime::new(2024, 2, 29, 23, 59, 59, 999_999_999).unwrap()),
		Value::DateTime(DateTime::new(1970, 1, 1, 0, 0, 0, 0).unwrap()),
		ValueType::DateTime,
	);
}

#[test]
fn date_values_mixed_with_none_keep_their_type() {
	// Dates on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::Date(Date::new(2024, 2, 29).unwrap()),
		Value::Date(Date::new(1999, 12, 31).unwrap()),
		ValueType::Date,
	);
}

#[test]
fn time_values_mixed_with_none_keep_their_type() {
	// Times on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::Time(Time::new(3, 4, 5, 6).unwrap()),
		Value::Time(Time::new(23, 59, 59, 0).unwrap()),
		ValueType::Time,
	);
}

#[test]
fn uuid4_values_mixed_with_none_keep_their_type() {
	// Uuids on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::Uuid4(Uuid4::generate()),
		Value::Uuid4(Uuid4::generate()),
		ValueType::Uuid4,
	);
}

#[test]
fn uuid7_values_mixed_with_none_keep_their_type() {
	// Uuids on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::Uuid7(IdentityId::root().value()),
		Value::Uuid7(IdentityId::anonymous().value()),
		ValueType::Uuid7,
	);
}

#[test]
fn identity_id_values_mixed_with_none_keep_their_type() {
	// Identities on both sides of a none row must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::IdentityId(IdentityId::root()),
		Value::IdentityId(IdentityId::system()),
		ValueType::IdentityId,
	);
}

#[test]
fn blob_values_mixed_with_none_keep_their_type() {
	// Blobs on both sides of a none row, the empty one included, must not read back as none.
	assert_values_between_none_rows_keep_type(
		Value::Blob(Blob::new(vec![0xde, 0xad, 0xbe, 0xef])),
		Value::Blob(Blob::new(vec![])),
		ValueType::Blob,
	);
}

#[test]
fn digest_values_mixed_with_none_keep_their_type() {
	// The column type must carry the digest inner type and accuracy, not the untyped none.
	let first = digest_of(&[1.0, 2.0, 3.0]);
	let second = digest_of(&[100.0]);
	let expected = first.get_type();
	assert_eq!(expected, second.get_type());

	assert_values_between_none_rows_keep_type(first, second, expected);
}

#[test]
fn list_values_mixed_with_none_keep_their_type() {
	// A list arrives as an Any value and must stay one instead of becoming none.
	assert_values_between_none_rows_keep_type(
		Value::Any(Box::new(Value::list_literal(vec![Value::int32(1), Value::int32(2)]))),
		Value::Any(Box::new(Value::list_literal(vec![]))),
		ValueType::Any,
	);
}

#[test]
fn typed_none_only_column_keeps_its_declared_type() {
	// A column of typed nones must report that type, not the untyped none.
	let result_sets = query("from [{ d: cast(none, duration) }, { d: none }]", Params::None);

	let (ty, values) = column(&result_sets, "d");
	assert_eq!(ty, TypeSpec::optional(ValueType::Duration));
	assert_eq!(values, vec![Value::none_of(ValueType::Duration), Value::none_of(ValueType::Duration)]);
}

#[test]
fn untyped_none_only_column_is_the_untyped_none() {
	// With no typed value or typed none to go on, the column must be the untyped none, never a Bool.
	let result_sets = query("from [{ v: none }, { v: none }]", Params::None);

	let (ty, values) = column(&result_sets, "v");
	assert_eq!(ty, TypeSpec::optional(ValueType::Any));
	assert_eq!(values, vec![Value::none(), Value::none()]);
}

#[test]
fn integer_column_with_an_uncastable_text_row_is_an_error_with_its_fragment() {
	// A row that cannot take the column type must fail loud instead of reading back as none.
	let err = query_err("from [{ v: 1 }, { v: 'abc' }]", Params::None);

	assert_eq!(err.fragment.text(), "abc", "got: {err:?}");
}

#[test]
fn uuid_column_with_an_uncastable_text_row_is_an_error_with_its_fragment() {
	// A kept uuid type must not turn a text row it cannot parse into a silent none.
	let err = query_err("from [{ v: uuid::v4() }, { v: 'not-a-uuid' }]", Params::None);

	assert_eq!(err.fragment.text(), "not-a-uuid", "got: {err:?}");
}

#[test]
fn digest_rows_with_different_accuracy_are_an_error_with_the_second_fragment() {
	// Two digests of different accuracy cannot share a column, so the second must fail loud, not become none.
	let mut other = Digest::new(ScalarType::Float64, 20_000).unwrap();
	other.add_value(&Value::float64(2.0)).unwrap();
	let params = Params::from(HashMap::from([
		("a".to_string(), digest_of(&[1.0])),
		("b".to_string(), Value::Digest(Box::new(other))),
	]));

	let err = query_err("from [{ v: $a }, { v: $b }]", params);

	assert_eq!(err.fragment.text(), "$b", "got: {err:?}");
}

#[test]
fn integer_rows_that_do_not_fit_a_narrow_type_keep_the_wide_type() {
	// Mixed integer rows widen like +, so a large row must keep a type at least as wide as its own and its value.
	let result_sets = query("from [{ v: 1 }, { v: 100000 }]", Params::None);
	let (ty, values) = column(&result_sets, "v");
	assert_eq!(ty, TypeSpec::bare(ValueType::Int64));
	assert_eq!(values, vec![Value::Int64(1), Value::Int64(100_000)]);

	let params = Params::from(HashMap::from([
		("a".to_string(), Value::Int8(1)),
		("b".to_string(), Value::Int128(i128::MAX)),
	]));
	let result_sets = query("from [{ v: $a }, { v: $b }]", params);
	let (ty, values) = column(&result_sets, "v");
	assert_eq!(ty, TypeSpec::bare(ValueType::Int128));
	assert_eq!(values, vec![Value::Int128(1), Value::Int128(i128::MAX)]);
}

#[test]
fn integer_column_does_not_silently_truncate_a_decimal_row() {
	// A fractional row after an integer row must either fail loud or keep 1.5, never read back as 1.
	let t = TestEngine::new();
	let r = t.inner().query_as(TestEngine::identity(), "from [{ v: 1 }, { v: 1.5 }]", Params::None);
	if r.error.is_some() {
		return;
	}

	let (_, values) = column(&r.result_sets, "v");
	assert_eq!(values[1].to_string(), "1.5", "got: {values:?}");
}

fn column_text(result_sets: &[ResultSet], name: &str) -> (TypeSpec, Vec<String>) {
	let (ty, values) = column(result_sets, name);
	(ty, values.iter().map(|value| value.to_string()).collect())
}

#[test]
fn integer_then_decimal_rows_widen_to_decimal_and_keep_both_values() {
	// Decimal holds every integer exactly, so the fractional row must not be cast down to the first row type.
	let result_sets = query("from [{ v: 1 }, { v: 1.5 }]", Params::None);

	assert_eq!(
		column_text(&result_sets, "v"),
		(
			TypeSpec::bare(ValueType::decimal(Precision::new(4), Scale::new(1))),
			vec!["1.0".to_string(), "1.5".to_string()]
		)
	);
}

#[test]
fn decimal_then_integer_rows_widen_to_decimal_and_keep_both_values() {
	// The widest row type must win in either order, never only the first row type.
	let result_sets = query("from [{ v: 1.5 }, { v: 1 }]", Params::None);

	assert_eq!(
		column_text(&result_sets, "v"),
		(
			TypeSpec::bare(ValueType::decimal(Precision::new(4), Scale::new(1))),
			vec!["1.5".to_string(), "1.0".to_string()]
		)
	);
}

#[test]
fn integer_then_float_rows_widen_to_float64_and_keep_both_values() {
	// An integer first row must not truncate a later float row to an integer.
	let result_sets = query("from [{ v: 1 }, { v: cast(1.5, float64) }]", Params::None);

	assert_eq!(
		column(&result_sets, "v"),
		(TypeSpec::bare(ValueType::Float64), vec![Value::float64(1.0), Value::float64(1.5)])
	);
}

#[test]
fn float_then_integer_rows_widen_to_float64_and_keep_both_values() {
	// A float first row must keep a later integer row at its exact value.
	let result_sets = query("from [{ v: cast(1.5, float64) }, { v: 1 }]", Params::None);

	assert_eq!(
		column(&result_sets, "v"),
		(TypeSpec::bare(ValueType::Float64), vec![Value::float64(1.5), Value::float64(1.0)])
	);
}

#[test]
fn integer_beyond_float64_precision_before_a_float_row_is_an_error_with_its_fragment() {
	// 2^53 + 1 has no exact float64, so widening must fail loud instead of storing 2^53.
	let err = query_err("from [{ v: 9007199254740993 }, { v: cast(1.5, float64) }]", Params::None);

	assert_eq!(err.code, "NUMBER_004", "got: {err:?}");
	assert_eq!(err.fragment.text(), "9007199254740993", "got: {err:?}");
}

#[test]
fn integer_beyond_float64_precision_after_a_float_row_is_an_error_with_its_fragment() {
	// The precision check must run for a late integer row too, not only for the first row.
	let err = query_err("from [{ v: cast(1.5, float64) }, { v: 9007199254740993 }]", Params::None);

	assert_eq!(err.code, "NUMBER_004", "got: {err:?}");
	assert_eq!(err.fragment.text(), "9007199254740993", "got: {err:?}");
}

#[test]
fn int128_sized_integer_with_a_decimal_row_widens_to_decimal_and_keeps_every_digit() {
	// The largest fixed integer must survive widening to decimal digit for digit.
	let result_sets = query("from [{ v: 170141183460469231731687303715884105727 }, { v: 1.5 }]", Params::None);

	assert_eq!(
		column_text(&result_sets, "v"),
		(
			TypeSpec::bare(ValueType::decimal(Precision::new(40), Scale::new(1))),
			vec!["170141183460469231731687303715884105727.0".to_string(), "1.5".to_string()]
		)
	);
}

#[test]
fn int128_sized_integer_with_a_float_row_is_an_error_with_its_fragment() {
	// A float64 cannot hold i128::MAX exactly, so the row must fail loud instead of rounding.
	let err = query_err(
		"from [{ v: 170141183460469231731687303715884105727 }, { v: cast(1.5, float64) }]",
		Params::None,
	);

	assert_eq!(err.code, "NUMBER_004", "got: {err:?}");
	assert_eq!(err.fragment.text(), "170141183460469231731687303715884105727", "got: {err:?}");
}

#[test]
fn decimal_then_float_rows_widen_to_decimal_and_keep_both_values() {
	// Decimal must absorb a float row instead of the float row forcing a lossy float64 column.
	let result_sets = query("from [{ v: 1.00000000000000000001 }, { v: cast(0.25, float64) }]", Params::None);

	assert_eq!(
		column_text(&result_sets, "v"),
		(
			TypeSpec::bare(ValueType::decimal(Precision::new(76), Scale::new(20))),
			vec!["1.00000000000000000001".to_string(), "0.25000000000000000000".to_string()]
		)
	);
}

#[test]
fn float_then_decimal_rows_widen_to_decimal_and_keep_every_digit() {
	// A float first row must not round a later high precision decimal row to float64.
	let result_sets = query("from [{ v: cast(0.25, float64) }, { v: 1.00000000000000000001 }]", Params::None);

	assert_eq!(
		column_text(&result_sets, "v"),
		(
			TypeSpec::bare(ValueType::decimal(Precision::new(76), Scale::new(20))),
			vec!["0.25000000000000000000".to_string(), "1.00000000000000000001".to_string()]
		)
	);
}

#[test]
fn float32_then_integer_beyond_float32_precision_keeps_the_integer_exact() {
	// 2^24 + 1 has no exact float32, so the column must widen to float64 rather than stay float32.
	let result_sets = query("from [{ v: cast(1.5, float32) }, { v: 16777217 }]", Params::None);

	assert_eq!(
		column(&result_sets, "v"),
		(TypeSpec::bare(ValueType::Float64), vec![Value::float64(1.5), Value::float64(16_777_217.0)])
	);
}

#[test]
fn inline_row_with_a_duplicate_column_is_an_error() {
	// Two values for a in one row are ambiguous, so the first must not be dropped in favour of the last.
	let err = query_err("from [{ a: 1, a: 2 }]", Params::None);

	assert_eq!(err.fragment.text(), "a", "got: {err:?}");
}
