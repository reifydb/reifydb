// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, str::FromStr, sync::Arc};

use reifydb_codec::{
	constraint::{decode_type_constraint_info, encode_type_constraint_info},
	json::{from::result_sets_from_json, to::result_sets_to_json},
	reader::Reader,
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions, rows::Rows,
	},
	row::{
		layout::RowLayout,
		shape::{RowFamily, RowShape},
		view::Row,
	},
	tag::ValueKind,
	typeinfo::{decode_type_spec, decode_value_type, encode_type_spec, encode_value_type},
	writer::Writer,
};
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::{
	Value,
	constraint::{TypeConstraint, precision::Precision, scale::Scale},
	decimal::Decimal,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};
use smallvec::SmallVec;

fn p(value: u8) -> Precision {
	Precision::new(value)
}

fn s(value: u8) -> Scale {
	Scale::new(value)
}

fn family_types() -> Vec<ValueType> {
	vec![
		ValueType::decimal(p(1), s(0)),
		ValueType::decimal(p(10), s(2)),
		ValueType::decimal(p(38), s(38)),
		ValueType::decimal(p(39), s(0)),
		ValueType::DECIMAL,
		ValueType::decimal(p(76), s(76)),
	]
}

fn decimal(text: &str) -> Decimal {
	Decimal::from_str(text).unwrap()
}

fn result_set(columns: Vec<(&str, FieldType, Vec<Value>)>) -> ResultSet {
	let len = columns.first().map_or(0, |(_, _, values)| values.len());
	let layout =
		RowLayout::overlay(columns.iter().map(|(name, field_type, _)| (name.to_string(), field_type.clone())))
			.unwrap();
	let rows = (0..len)
		.map(|row| {
			Row::new(SmallVec::new(), columns.iter().map(|(_, _, values)| values[row].clone()).collect())
		})
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn decimals(scale: Scale, values: impl IntoIterator<Item = Decimal>) -> Vec<Value> {
	values.into_iter().map(|value| Value::Decimal(value.rescale(scale.value()).unwrap())).collect()
}

fn masked(values: Vec<Value>, inner: ValueType, defined: &[bool]) -> Vec<Value> {
	values.into_iter()
		.zip(defined)
		.map(|(value, defined)| match defined {
			true => value,
			false => Value::none_of(inner.clone()),
		})
		.collect()
}

#[test]
fn typeinfo_carries_precision_and_scale_bare_and_optional() {
	// The optional bit shares the tag byte with the kind, so setting it must not drop the params.
	for base in family_types() {
		for item in [TypeSpec::bare(base.clone()), TypeSpec::optional(base)] {
			let mut buf = Vec::new();
			encode_type_spec(&mut Writer::new(&mut buf), &item).unwrap();
			let mut reader = Reader::new(&buf);
			assert_eq!(decode_type_spec(&mut reader).unwrap(), item, "{item}");
			assert!(reader.is_empty(), "{item} left trailing bytes");
		}
	}
}

#[test]
fn typeinfo_rejects_params_no_layout_can_hold() {
	// A corrupt precision or scale byte must fail decode rather than build a type with no storage width.
	let mut dec = Vec::new();
	encode_value_type(&mut Writer::new(&mut dec), &ValueType::decimal(p(5), s(2))).unwrap();
	*dec.last_mut().unwrap() = 6;
	assert!(decode_value_type(&mut Reader::new(&dec)).is_err(), "scale past precision");
}

#[test]
fn a_family_type_constraint_round_trips_including_options() {
	// An optional family column must keep the params, or it decodes at the defaults.
	for base in family_types() {
		for tc in [TypeConstraint::of(base.clone()), TypeConstraint::optional_of(base.clone())] {
			let mut bytes = Vec::new();
			encode_type_constraint_info(&mut Writer::new(&mut bytes), &tc).unwrap();
			let decoded = decode_type_constraint_info(&mut Reader::new(&bytes)).unwrap();
			assert_eq!(decoded.get_type(), base, "{base}");
			assert_eq!(decoded.is_optional(), tc.is_optional(), "{base}");
		}
	}
}

#[test]
fn row_values_round_trip_at_both_slot_widths() {
	let types = vec![ValueType::decimal(p(38), s(4)), ValueType::decimal(p(76), s(4))];
	let shape = RowShape::testing(RowFamily::Pod, &types);
	let values = vec![
		Value::Decimal(decimal("-1234.5")),
		Value::Decimal(decimal(&format!("{}.{}", "9".repeat(72), "9".repeat(4)))),
	];
	let mut row = shape.allocate_pod();
	shape.set_values(&mut row, &values).expect("test row value must encode");
	// Slots never spill, so the row must stay at its static size whatever the magnitude.
	assert_eq!(row.len(), shape.total_static_size());
	for (index, expected) in values.iter().enumerate() {
		let actual = shape.get_value(&row, index);
		assert_eq!(&actual, expected, "field {index}");
		if let Value::Decimal(read) = actual {
			assert_eq!(read.scale(), 4, "field {index} must read back at the column scale");
		}
	}
	for (index, ty) in types.iter().enumerate() {
		shape.set_value(&mut row, index, &Value::none_of(ty.clone())).expect("test row value must encode");
		assert!(!row.is_defined(index));
	}
}

#[test]
fn json_result_sets_keep_precision_scale_and_values() {
	let result_set = result_set(vec![
		(
			"d",
			FieldType::from(ValueType::decimal(p(10), s(2))),
			decimals(s(2), [decimal("1.5"), decimal("-99999999.99")]),
		),
		(
			"od",
			FieldType {
				optional: true,
				..FieldType::from(ValueType::decimal(p(50), s(3)))
			},
			masked(
				decimals(s(3), [decimal("0.001"), decimal("0")]),
				ValueType::decimal(p(50), s(3)),
				&[true, false],
			),
		),
	]);
	// The text form alone loses the column type, so the wire type must carry the params back.
	let decoded = result_sets_from_json(&result_sets_to_json(from_ref(&result_set)).unwrap()).unwrap();
	assert_eq!(decoded.len(), 1);
	let (want_columns, got_columns) = (
		typed_columns(&result_set.layout, &result_set.rows),
		typed_columns(&decoded[0].layout, &decoded[0].rows),
	);
	assert_eq!(want_columns.len(), got_columns.len());
	for ((name, want_type, want), (got_name, got_type, got)) in want_columns.iter().zip(&got_columns) {
		assert_eq!(name, got_name);
		assert_eq!(want_type, got_type, "{}", name);
		for row in 0..want.len() {
			let (a, b) = (want[row].clone(), got[row].clone());
			assert_eq!(a, b, "{} row {row}", name);
			if let (Value::Decimal(a), Value::Decimal(b)) = (&a, &b) {
				assert_eq!(a.scale(), b.scale(), "{} row {row}", name);
			}
		}
	}
}

fn decimal5_2_result_set_bytes() -> Vec<u8> {
	let result_set = result_set(vec![(
		"n",
		FieldType::from(ValueType::decimal(p(5), s(2))),
		decimals(s(2), [decimal("123.45")]),
	)]);
	encode_result_sets(&[result_set], &EncodeOptions::none()).unwrap()
}

fn patched_decode_error(patch: impl Fn(&mut Vec<u8>)) -> String {
	let mut bytes = decimal5_2_result_set_bytes();
	patch(&mut bytes);
	let error = decode_result_sets(&bytes).unwrap_err();
	format!("{error} {error:?}")
}

fn params_offset(bytes: &[u8]) -> usize {
	bytes.windows(2).rposition(|window| window == [5, 2]).expect("the decimal(5, 2) column carries [5, 2] as extra")
}

fn descriptor_offset(bytes: &[u8]) -> usize {
	let descriptor = [ValueKind::Decimal.byte(), 0, 0, 0, 1, 0];
	bytes.windows(descriptor.len())
		.position(|window| window == descriptor)
		.expect("the plain decimal column descriptor")
}

#[test]
fn a_result_set_column_whose_values_exceed_its_precision_is_rejected() {
	// Narrowing the declared precision below the data must fail decode instead of building an invalid array.
	let error = patched_decode_error(|bytes| {
		let at = params_offset(bytes);
		bytes[at] = 4;
	});
	assert!(error.contains("more digits than precision"), "{error}");
}

#[test]
fn a_result_set_decimal_column_with_a_scale_past_its_precision_is_rejected() {
	// A scale above the precision has no valid layout, so the header must fail decode instead of reading the data.
	let error = patched_decode_error(|bytes| {
		let at = params_offset(bytes);
		bytes[at + 1] = 6;
	});
	assert!(error.contains("invalid scale 6"), "{error}");
}

#[test]
fn a_result_set_family_column_under_dict_encoding_is_rejected() {
	// The family has no dict layout, so reading the data as dict indices would invent values.
	let error = patched_decode_error(|bytes| {
		let at = descriptor_offset(bytes);
		bytes[at + 1] = 1;
	});
	assert!(error.contains("Dict encoding not supported"), "{error}");
}
