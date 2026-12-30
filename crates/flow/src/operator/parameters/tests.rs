// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_model::flow::parameter::{DeclaredParameter, ParameterKind};
use reifydb_testing::flow::rows::layout_of;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::check_parameters;

const EVERY_KIND: [ParameterKind; 6] = [
	ParameterKind::Text,
	ParameterKind::Bool,
	ParameterKind::Integer,
	ParameterKind::Number,
	ParameterKind::Duration,
	ParameterKind::Column,
];

fn declared(name: &str, kind: ParameterKind, required: bool) -> DeclaredParameter {
	DeclaredParameter {
		name: name.to_string(),
		kind,
		required,
		description: String::new(),
	}
}

fn check(declared: &[DeclaredParameter], given: Vec<(&str, Value)>) -> Result<HashMap<String, Value>, ValueError> {
	let given = given.into_iter().map(|(name, value)| (name.to_string(), value)).collect();
	let input = layout_of(&[
		("price", TypeSpec::bare(ValueType::Float64)),
		("volume", TypeSpec::bare(ValueType::Float64)),
	]);
	check_parameters("probe", declared, given, Some(&input))
}

fn refusal(declared: &[DeclaredParameter], given: Vec<(&str, Value)>) -> (String, String) {
	let error = check(declared, given).expect_err("the parameters must be refused").diagnostic();
	(error.code, format!("{} {}", error.message, error.help.unwrap_or_default()))
}

fn accepts(kind: ParameterKind, value: Value) -> bool {
	match check(&[declared("p", kind, true)], vec![("p", value)]) {
		Ok(_) => true,
		Err(error) => {
			let error = error.diagnostic();
			assert_eq!(error.code, "FLOW_109", "a wrong type must be reported as one: {}", error.message);
			false
		}
	}
}

#[test]
fn an_unknown_name_is_refused_with_the_names_the_operator_takes() {
	// Without the known names the user cannot see which one was meant.
	let takes =
		[declared("price", ParameterKind::Column, false), declared("min_change", ParameterKind::Number, false)];
	let (code, text) = refusal(&takes, vec![("prize", Value::utf8("price"))]);
	assert_eq!(code, "FLOW_108");
	for part in ["probe", "prize", "price", "min_change"] {
		assert!(text.contains(part), "the error must name {part}: {text}");
	}
}

#[test]
fn an_empty_declaration_takes_no_parameter_at_all() {
	// An empty list must never mean that nothing is checked.
	assert_eq!(refusal(&[], vec![("anything", Value::utf8("x"))]).0, "FLOW_108");
	assert!(check(&[], vec![]).expect("no parameter is given").is_empty());
}

#[test]
fn the_same_mistakes_always_give_the_same_error() {
	// The given names come from a hash map, without an order the error would change from start to start.
	for _ in 0..20 {
		let (_, text) =
			refusal(&[], vec![("b", Value::utf8("x")), ("a", Value::utf8("x")), ("c", Value::utf8("x"))]);
		assert!(text.contains("'a'"), "the first name in order must be reported: {text}");
	}
}

#[test]
fn every_kind_takes_its_own_values_and_refuses_the_others() {
	// A kind that lets another type through moves the error to the first row or loses it.
	let values = [
		("text", Value::utf8("price"), vec![ParameterKind::Text, ParameterKind::Column]),
		("bool", Value::Bool(true), vec![ParameterKind::Bool]),
		("int8", Value::Int8(1), vec![ParameterKind::Integer, ParameterKind::Number]),
		("int128", Value::Int128(1), vec![ParameterKind::Integer, ParameterKind::Number]),
		("uint8", Value::Uint8(1), vec![ParameterKind::Integer, ParameterKind::Number]),
		("uint128", Value::Uint128(1), vec![ParameterKind::Integer, ParameterKind::Number]),
		("float32", Value::float32(1.5), vec![ParameterKind::Number]),
		("float64", Value::float64(1.5), vec![ParameterKind::Number]),
		("decimal", Value::Decimal(Decimal::from(1)), vec![ParameterKind::Number]),
		("duration", Value::Duration(Duration::from_seconds_const(1)), vec![ParameterKind::Duration]),
	];
	for (name, value, takers) in values {
		for kind in EVERY_KIND {
			if name == "text" && kind == ParameterKind::Duration {
				continue;
			}
			assert_eq!(accepts(kind, value.clone()), takers.contains(&kind), "{name} for {kind:?}");
		}
	}
}

#[test]
fn a_value_no_kind_stands_for_is_refused_by_every_kind() {
	// A kind that takes them as anything would hand the operator a value it has no reader for.
	let values = [
		("date", Value::Date(Date::new(2023, 1, 1).expect("a real day"))),
		("datetime", Value::DateTime(DateTime::new(2023, 1, 1, 12, 30, 45, 0).expect("a real instant"))),
		("time", Value::Time(Time::new(12, 30, 45, 0).expect("a real time"))),
		("uuid4", Value::Uuid4(Uuid4::default())),
		("uuid7", Value::Uuid7(Uuid7::default())),
		("identity", Value::IdentityId(IdentityId::default())),
		("blob", Value::Blob(Blob::new(vec![1]))),
	];
	for (name, value) in values {
		for kind in EVERY_KIND {
			assert!(!accepts(kind, value.clone()), "{name} for {kind:?}");
			assert!(!accepts(kind, Value::any(value.clone())), "{name} inside any for {kind:?}");
		}
	}
}

#[test]
fn a_missing_required_parameter_is_refused_and_an_optional_one_is_not() {
	// Swapped flags would refuse every view that relies on a default.
	let takes = |required| [declared("period", ParameterKind::Integer, required)];
	let (code, text) = refusal(&takes(true), vec![]);
	assert_eq!(code, "FLOW_110");
	assert!(text.contains("probe") && text.contains("'period'"), "{text}");
	assert!(check(&takes(false), vec![]).expect("an optional one may be missing").is_empty());
}

#[test]
fn none_counts_as_missing() {
	// Operators read none as not set, so a required none would come back as an error of the operator.
	let given = || vec![("period", Value::none())];
	assert_eq!(refusal(&[declared("period", ParameterKind::Integer, true)], given()).0, "FLOW_110");
	check(&[declared("period", ParameterKind::Integer, false)], given()).expect("none is not a wrong type");
}

#[test]
fn a_text_becomes_a_duration_only_where_one_is_declared() {
	// The operator reads a real duration, a text that stays one is refused by its reader.
	let second = Value::Duration(Duration::from_seconds_const(1));
	let duration = [declared("rollup", ParameterKind::Duration, true)];
	for given in [Value::utf8("1s"), second.clone()] {
		assert_eq!(check(&duration, vec![("rollup", given)]).expect("both spellings fit")["rollup"], second);
	}
	let text = [declared("label", ParameterKind::Text, true)];
	assert_eq!(
		check(&text, vec![("label", Value::utf8("1s"))]).expect("a text fits")["label"],
		Value::utf8("1s"),
		"a declared text must never be converted"
	);
}

#[test]
fn a_text_that_is_no_duration_is_refused() {
	// Falling back to none would let the operator run with its default.
	for wrong in ["", "1", "soon", "1 parsec"] {
		let (code, text) = refusal(
			&[declared("rollup", ParameterKind::Duration, false)],
			vec![("rollup", Value::utf8(wrong))],
		);
		assert_eq!(code, "FLOW_111", "{wrong:?}");
		assert!(text.contains("'rollup'") && text.contains(&format!("'{wrong}'")), "{text}");
	}
}

#[test]
fn a_column_the_input_does_not_have_is_refused_with_the_columns_it_has() {
	// Treated like a text, the operator would skip every row and never say anything.
	let takes = [declared("value", ParameterKind::Column, false)];
	check(&takes, vec![("value", Value::utf8("price"))]).expect("the input has this column");
	let (code, text) = refusal(&takes, vec![("value", Value::utf8("prise"))]);
	assert_eq!(code, "FLOW_112");
	for part in ["probe", "'value'", "'prise'", "price", "volume"] {
		assert!(text.contains(part), "the error must name {part}: {text}");
	}
}

#[test]
fn every_item_of_a_list_is_checked() {
	// Looking at the first item alone would let the second one reach the operator.
	let numbers = [declared("targets", ParameterKind::List(&ParameterKind::Number), false)];
	let list = |items: Vec<Value>| vec![("targets", Value::list(items, TypeSpec::bare(ValueType::Any)))];
	check(&numbers, list(vec![Value::Int8(1), Value::float64(1.05)])).expect("both items are numbers");
	assert_eq!(refusal(&numbers, list(vec![Value::Int8(1), Value::utf8("2")])).0, "FLOW_109");
	assert_eq!(
		refusal(&numbers, vec![("targets", Value::float64(1.05))]).0,
		"FLOW_109",
		"a single value is no list"
	);
	let columns = [declared("columns", ParameterKind::List(&ParameterKind::Column), false)];
	let given = vec![(
		"columns",
		Value::list(vec![Value::utf8("price"), Value::utf8("prise")], TypeSpec::bare(ValueType::Any)),
	)];
	assert_eq!(refusal(&columns, given).0, "FLOW_112", "the columns inside a list must be looked up too");
}

#[test]
fn the_texts_inside_a_list_of_durations_are_converted() {
	// A conversion only at the top would leave a list of texts the operator cannot read.
	let takes = [declared("steps", ParameterKind::List(&ParameterKind::Duration), true)];
	let given = vec![(
		"steps",
		Value::list(vec![Value::utf8("1s"), Value::utf8("2s")], TypeSpec::bare(ValueType::Any)),
	)];
	let checked = check(&takes, given).expect("both are durations");
	let Value::List(items, _) = &checked["steps"] else {
		panic!("a list must stay a list: {:?}", checked["steps"]);
	};
	assert_eq!(items, &[1, 2].map(|seconds| Value::Duration(Duration::from_seconds_const(seconds))),);
}
