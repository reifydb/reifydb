// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Write as _, sync::Arc};

use reifydb_codec::{
	result_set::{
		ResultSet,
		decode::decode_result_sets,
		encode::encode_result_sets,
		format::{Encoding, MESSAGE_HEADER_SIZE, RESULT_SET_HEADER_SIZE},
		options::EncodeOptions,
		rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::{
	Value,
	dictionary::DictionaryEntryId,
	digest::Digest,
	value_type::{ValueType, field::FieldType, scalar::ScalarType},
};
use smallvec::{SmallVec, smallvec};

const ENCODING_AT: usize = MESSAGE_HEADER_SIZE + RESULT_SET_HEADER_SIZE + 1;

const PINS: &[Pin] = &[
	Pin {
		name: "plain_option_int32",
		encoding: Encoding::Plain,
		bytes: "52424346010000000100000049000000030000000100000039000000060001000100000003000000010000000c00000000000000000000006300000005010000000100000003000000",
	},
	Pin {
		name: "plain_option_int32_zero_nones",
		encoding: Encoding::Plain,
		bytes: "52424346010000000100000049000000030000000100000039000000060001000100000003000000010000000c00000000000000000000006300000007010000000200000003000000",
	},
	Pin {
		name: "dict_option_utf8",
		encoding: Encoding::Dict,
		bytes: "5242434601000000010000005b00000008000000010000004b0000000901010001000000080000000100000008000000000000001600000063000000b7000100020100020003000000000000000100000002000000020000007879",
	},
	Pin {
		name: "rle_option_int32",
		encoding: Encoding::Rle,
		bytes: "5242434601000000010000004d00000008000000010000003d0000000602010001000000080000000100000010000000000000000000000063000000e705000000050000000700000003000000",
	},
	Pin {
		name: "delta_option_int32",
		encoding: Encoding::Delta,
		bytes: "52424346010000000100000049000000080000000100000039000000060301000100000008000000010000000c000000000000000000000063000000f7010a00000001010002010101",
	},
	Pin {
		name: "plain_option_any",
		encoding: Encoding::Plain,
		bytes: "5242434601000000010000004c00000003000000010000003c000000180001000100000003000000010000000f00000000000000000000006300000005180609000000001818090100000078",
	},
	Pin {
		name: "plain_option_digest",
		encoding: Encoding::Plain,
		bytes: "5242434601000000010000006b00000003000000010000005b0000001e00010001000000030000000100000019000000100000000500000063000000050103904e000000000200012e010103904e000000018c010100000000000d0000000d000000190000000310270000",
	},
	Pin {
		name: "plain_option_dictionary_id",
		encoding: Encoding::Plain,
		bytes: "524243460100000001000000420000000300000001000000320000001900010001000000030000000100000004000000000000000100000063000000050103000909",
	},
];
const REJECTED_PINS: &[(&str, usize, &str)] = &[
	(
		"plain_option_option_int32",
		2,
		"5242434601000000010000004a00000003000000010000003a000000860001000100000003000000020000000c0000000000000000000000630000000305070000000000000009000000",
	),
	(
		"plain_option_option_option_int32",
		3,
		"5242434601000000010000004f00000004000000010000003f000000c600010001000000040000000300000010000000000000000000000063000000070b0d01000000000000000000000004000000",
	),
];

struct Pin {
	name: &'static str,
	encoding: Encoding,
	bytes: &'static str,
}

type Column = (ValueType, Vec<Value>);

fn option((value_type, values): Column, defined: &[bool]) -> (FieldType, Vec<Value>) {
	assert_eq!(values.len(), defined.len(), "the defined mask fits the column");
	let values = values
		.into_iter()
		.zip(defined)
		.map(|(value, defined)| match defined {
			true => value,
			false => Value::none_of(value_type.clone()),
		})
		.collect();
	(
		FieldType {
			optional: true,
			..FieldType::from(value_type)
		},
		values,
	)
}

fn int32(values: &[i32]) -> Column {
	(ValueType::Int32, values.iter().map(|value| Value::Int32(*value)).collect())
}

fn utf8(values: &[&str]) -> Column {
	(ValueType::Utf8, values.iter().map(|value| Value::Utf8(value.to_string())).collect())
}

fn float_digest(values: &[f64]) -> Digest {
	let mut digest = Digest::new(ScalarType::Float64, 10_000).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	digest
}

fn fixtures() -> Vec<(&'static str, EncodeOptions, (FieldType, Vec<Value>))> {
	vec![
		("plain_option_int32", EncodeOptions::none(), option(int32(&[1, 99, 3]), &[true, false, true])),
		(
			"plain_option_int32_zero_nones",
			EncodeOptions::none(),
			option(int32(&[1, 2, 3]), &[true, true, true]),
		),
		(
			"dict_option_utf8",
			EncodeOptions::forced(Encoding::Dict),
			option(
				utf8(&["x", "y", "x", "", "y", "x", "", "x"]),
				&[true, true, true, false, true, true, false, true],
			),
		),
		(
			"rle_option_int32",
			EncodeOptions::forced(Encoding::Rle),
			option(int32(&[5, 5, 5, 0, 0, 7, 7, 7]), &[true, true, true, false, false, true, true, true]),
		),
		(
			"delta_option_int32",
			EncodeOptions::forced(Encoding::Delta),
			option(
				int32(&[10, 11, 12, 0, 14, 15, 16, 17]),
				&[true, true, true, false, true, true, true, true],
			),
		),
		(
			"plain_option_any",
			EncodeOptions::none(),
			option(
				(
					ValueType::Any,
					vec![
						Value::Any(Box::new(Value::Int32(9))),
						Value::none_of(ValueType::Any),
						Value::Any(Box::new(Value::Utf8("x".to_string()))),
					],
				),
				&[true, false, true],
			),
		),
		(
			"plain_option_digest",
			EncodeOptions::none(),
			option(
				(
					ValueType::digest(ScalarType::Float64, 10_000),
					vec![
						Value::Digest(Box::new(float_digest(&[1.0, 2.5]))),
						Value::none_of(ValueType::digest(ScalarType::Float64, 10_000)),
						Value::Digest(Box::new(float_digest(&[-4.0]))),
					],
				),
				&[true, false, true],
			),
		),
		(
			"plain_option_dictionary_id",
			EncodeOptions::none(),
			option(
				(
					ValueType::DictionaryId(ScalarType::Utf8),
					vec![
						Value::dictionary_id(DictionaryEntryId::U8(3), ScalarType::Utf8),
						Value::dictionary_id(DictionaryEntryId::U8(0), ScalarType::Utf8),
						Value::dictionary_id(DictionaryEntryId::U8(9), ScalarType::Utf8),
					],
				),
				&[true, false, true],
			),
		),
	]
}

fn result_set((field_type, values): (FieldType, Vec<Value>)) -> ResultSet {
	ResultSet {
		layout: Arc::new(RowLayout::overlay([("c".to_string(), field_type)]).unwrap()),
		rows: Rows::new(values.into_iter().map(|value| Row::new(SmallVec::new(), smallvec![value])).collect()),
		op: None,
	}
}

fn columns(result_set: &ResultSet) -> Vec<(String, FieldType, Vec<Value>)> {
	typed_columns(&result_set.layout, &result_set.rows)
}

fn hex(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len() * 2);
	for byte in bytes {
		write!(out, "{byte:02x}").unwrap();
	}
	out
}

fn unhex(text: &str) -> Vec<u8> {
	(0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap()).collect()
}

fn pin(name: &str) -> &'static Pin {
	PINS.iter().find(|pin| pin.name == name).unwrap_or_else(|| panic!("no pin for fixture {name}"))
}

fn decode_single(name: &str, bytes: &[u8]) -> Result<ResultSet, String> {
	let mut result_sets = decode_result_sets(bytes).map_err(|err| format!("{name}: decode failed: {err}"))?;
	if result_sets.len() != 1 {
		return Err(format!("{name}: decoded {} result sets, expected exactly one", result_sets.len()));
	}
	Ok(result_sets.remove(0))
}

fn report(mismatches: Vec<String>) {
	assert!(mismatches.is_empty(), "RBCF output drifted from the pins:\n{}", mismatches.join("\n"));
}

#[test]
fn every_fixture_has_exactly_one_pin() {
	// A fixture that loses its pin would stop guarding its wire bytes without any test going red.
	let fixture_names: Vec<&str> = fixtures().iter().map(|(name, _, _)| *name).collect();
	let pin_names: Vec<&str> = PINS.iter().map(|pin| pin.name).collect();
	assert_eq!(fixture_names, pin_names);
}

#[test]
fn option_columns_encode_to_the_pinned_rbcf_bytes() {
	// RBCF reaches TypeScript clients and older peers, so every byte must stay exactly as pinned.
	let mismatches = fixtures()
		.into_iter()
		.flat_map(|(name, options, data)| {
			let pin = pin(name);
			let bytes = encode_result_sets(&[result_set(data)], &options).unwrap();
			let actual = hex(&bytes);
			[
				(actual != pin.bytes).then(|| format!("{name} bytes: \"{actual}\"")),
				(bytes[ENCODING_AT] != pin.encoding as u8).then(|| {
					format!(
						"{name}: encoding byte {} but the pin expects {:?}",
						bytes[ENCODING_AT], pin.encoding
					)
				}),
			]
		})
		.flatten()
		.collect();
	report(mismatches);
}

#[test]
fn pinned_rbcf_bytes_decode_to_the_fixture() {
	// Bytes a previous build wrote must read back with the same type and the same value or typed none per row.
	let mismatches = fixtures()
		.into_iter()
		.filter_map(|(name, _, expected)| {
			let expected = result_set(expected);
			match decode_single(name, &unhex(pin(name).bytes)) {
				Err(err) => Some(err),
				Ok(decoded) => {
					let (decoded, expected) = (columns(&decoded), columns(&expected));
					let names: Vec<&str> =
						decoded.iter().map(|(name, _, _)| name.as_str()).collect();
					match (names == ["c"], decoded.first(), expected.first()) {
						(false, _, _) => Some(format!("{name}: decoded columns {names:?}")),
						(true, Some((_, decoded_type, _)), Some((_, expected_type, _)))
							if decoded_type != expected_type =>
						{
							Some(format!(
								"{name}: decoded type {decoded_type:?}, expected {expected_type:?}"
							))
						}
						(true, Some((_, _, decoded_values)), Some((_, _, expected_values)))
							if decoded_values != expected_values =>
						{
							Some(format!(
								"{name}: decoded {decoded_values:?}, expected {expected_values:?}"
							))
						}
						_ => None,
					}
				}
			}
		})
		.collect();
	report(mismatches);
}

#[test]
fn decoded_option_columns_re_encode_to_the_pinned_bytes() {
	// Re-encoding a decoded result set must give exactly the pinned bytes, otherwise relays alter result sets.
	let mismatches = fixtures()
		.into_iter()
		.filter_map(|(name, options, _)| {
			let pinned = pin(name).bytes;
			match decode_single(name, &unhex(pinned)) {
				Err(err) => Some(err),
				Ok(decoded) => {
					let actual = hex(&encode_result_sets(&[decoded], &options).unwrap());
					(actual != pinned).then(|| format!("{name} re-encoded: \"{actual}\""))
				}
			}
		})
		.collect();
	report(mismatches);
}

#[test]
fn nested_option_pins_are_rejected_on_decode() {
	// Bit 7 of a type byte is free, so the old depth two and three bytes must never decode.
	for (name, _, bytes) in REJECTED_PINS {
		let error = decode_single(name, &unhex(bytes)).map(|result_set| result_set.rows.len()).unwrap_err();
		let expected = format!("unknown type code: {}", unhex(bytes)[28]);
		assert!(error.contains(&expected), "{error}");
	}
}
