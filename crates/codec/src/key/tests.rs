// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, iter::repeat_n};

use ethnum::I256;
use reifydb_value::{
	error::{TypeError, ValueError},
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use uuid::{Builder, Uuid};

use crate::{
	key::{
		DECIMAL_EXPONENT_BIAS, DECIMAL_POSITIVE, DECIMAL_TERMINATOR, decode_fixed, decode_i64, decode_u8,
		decode_u16, decode_u32, decode_u64, decode_u64_asc, decode_u128, decode_u128_asc, decode_u128_varint,
		encode_bool, encode_bytes, encode_f32, encode_f64, encode_fixed, encode_i8, encode_i16, encode_i32,
		encode_i64, encode_i128, encode_u8, encode_u16, encode_u32, encode_u64, encode_u64_asc, encode_u128,
		encode_u128_asc, encode_u128_varint,
		serializer::KeySerializer,
		sort::SortOrder,
		value::{extend_value_with_direction, read_value_with_direction},
	},
	tag::ValueKind,
};

const DIRECTIONS: [SortOrder; 2] = [SortOrder::Asc, SortOrder::Desc];

const DECIMAL_ASC: u8 = !23u8;

fn assert_descending<T, F>(label: &str, ascending: &[T], encode: F)
where
	T: Copy + Debug,
	F: Fn(T) -> Vec<u8>,
{
	assert!(ascending.len() >= 2, "{label}: needs at least two samples to exercise a direction");
	for window in ascending.windows(2) {
		let (low, high) = (window[0], window[1]);
		let low_bytes = encode(low);
		let high_bytes = encode(high);
		assert!(
			low_bytes > high_bytes,
			"{label} is not descending: {low:?} sorts before {high:?} by value, so its encoding \
			 must sort after, but got {low_bytes:02x?} vs {high_bytes:02x?}"
		);
	}
}

fn assert_ascending<T, F>(label: &str, ascending: &[T], encode: F)
where
	T: Copy + Debug,
	F: Fn(T) -> Vec<u8>,
{
	assert!(ascending.len() >= 2, "{label}: needs at least two samples to exercise a direction");
	for window in ascending.windows(2) {
		let (low, high) = (window[0], window[1]);
		let low_bytes = encode(low);
		let high_bytes = encode(high);
		assert!(
			low_bytes < high_bytes,
			"{label} is not ascending: {low:?} sorts before {high:?} by value, so its encoding \
			 must too, but got {low_bytes:02x?} vs {high_bytes:02x?}"
		);
	}
}

fn bytes_of(input: &[u8]) -> Vec<u8> {
	let mut out = Vec::new();
	encode_bytes(input, &mut out);
	out
}

fn raw_of(input: &[u8]) -> Vec<u8> {
	let mut serializer = KeySerializer::new();
	serializer.extend_raw(input);
	serializer.finish().to_vec()
}

fn varint_of(value: u128) -> Vec<u8> {
	let mut out = Vec::new();
	encode_u128_varint(value, &mut out);
	out
}

#[test]
fn encode_bool_sorts_true_before_false() {
	assert_eq!(encode_bool(true), 0x00);
	assert_eq!(encode_bool(false), 0x01);
	assert!(encode_bool(true) < encode_bool(false));
}

#[test]
fn unsigned_integer_encoders_are_descending() {
	assert_descending("encode_u8", &[0u8, 1, 0x7f, 0x80, 0xfe, u8::MAX], |v| vec![encode_u8(v)]);
	assert_descending("encode_u16", &[0u16, 1, 0x00ff, 0x0100, u16::MAX], |v| encode_u16(v).to_vec());
	assert_descending("encode_u32", &[0u32, 1, 0xffff, 0x0001_0000, u32::MAX], |v| encode_u32(v).to_vec());
	assert_descending("encode_u64", &[0u64, 1, u32::MAX as u64, 1u64 << 40, u64::MAX], |v| encode_u64(v).to_vec());
	assert_descending("encode_u128", &[0u128, 1, u64::MAX as u128, 1u128 << 100, u128::MAX], |v| {
		encode_u128(v).to_vec()
	});
}

#[test]
fn unsigned_integer_encoders_round_trip() {
	for value in [0u8, 1, 0x7f, 0x80, u8::MAX] {
		assert_eq!(decode_u8(encode_u8(value)), value);
	}
	for value in [0u16, 1, 0x0100, u16::MAX] {
		assert_eq!(decode_u16(encode_u16(value)), value);
	}
	for value in [0u32, 1, 0x0001_0000, u32::MAX] {
		assert_eq!(decode_u32(encode_u32(value)), value);
	}
	for value in [0u64, 1, 1u64 << 40, u64::MAX] {
		assert_eq!(decode_u64(encode_u64(value)), value);
	}
	for value in [0u128, 1, 1u128 << 100, u128::MAX] {
		assert_eq!(decode_u128(encode_u128(value)), value);
	}
}

#[test]
fn signed_integer_encoders_are_descending_across_the_sign_boundary() {
	assert_descending("encode_i8", &[i8::MIN, -1, 0, 1, i8::MAX], |v| encode_i8(v).to_vec());
	assert_descending("encode_i16", &[i16::MIN, -1, 0, 1, i16::MAX], |v| encode_i16(v).to_vec());
	assert_descending("encode_i32", &[i32::MIN, -1, 0, 1, i32::MAX], |v| encode_i32(v).to_vec());
	assert_descending("encode_i64", &[i64::MIN, -1, 0, 1, i64::MAX], |v| encode_i64(v).to_vec());
	assert_descending("encode_i128", &[i128::MIN, -1, 0, 1, i128::MAX], |v| encode_i128(v).to_vec());
}

#[test]
fn signed_integer_encoders_round_trip() {
	for value in [i64::MIN, -1, 0, 1, i64::MAX] {
		assert_eq!(decode_i64(encode_i64(value)), value);
	}
}

#[test]
fn float_encoders_are_descending_across_the_sign_boundary() {
	assert_descending(
		"encode_f32",
		&[
			f32::NEG_INFINITY,
			-1.0e38,
			-1.0,
			-f32::MIN_POSITIVE,
			0.0,
			f32::MIN_POSITIVE,
			1.0,
			1.0e38,
			f32::INFINITY,
		],
		|v| encode_f32(v).to_vec(),
	);
	assert_descending(
		"encode_f64",
		&[
			f64::NEG_INFINITY,
			-1.0e308,
			-1.0,
			-f64::MIN_POSITIVE,
			0.0,
			f64::MIN_POSITIVE,
			1.0,
			1.0e308,
			f64::INFINITY,
		],
		|v| encode_f64(v).to_vec(),
	);
}

#[test]
fn negative_zero_encodes_distinctly_from_positive_zero_and_sorts_below_it() {
	assert_ne!(encode_f64(-0.0), encode_f64(0.0));
	assert!(encode_f64(-0.0) > encode_f64(0.0));
	assert_ne!(encode_f32(-0.0), encode_f32(0.0));
	assert!(encode_f32(-0.0) > encode_f32(0.0));
}

#[test]
fn the_asc_variants_are_ascending() {
	assert_ascending("encode_u64_asc", &[0u64, 1, u32::MAX as u64, 1u64 << 40, u64::MAX], |v| {
		encode_u64_asc(v).to_vec()
	});
	assert_ascending("encode_u128_asc", &[0u128, 1, u64::MAX as u128, 1u128 << 100, u128::MAX], |v| {
		encode_u128_asc(v).to_vec()
	});
}

#[test]
fn the_asc_variants_are_the_exact_inverse_of_their_descending_twins() {
	for value in [0u64, 1, 42, 1u64 << 40, u64::MAX] {
		let descending = encode_u64(value);
		let ascending = encode_u64_asc(value);
		for (d, a) in descending.iter().zip(ascending.iter()) {
			assert_eq!(*d, !*a, "encode_u64 and encode_u64_asc disagree for {value}");
		}
	}
	for value in [0u128, 1, 42, 1u128 << 100, u128::MAX] {
		let descending = encode_u128(value);
		let ascending = encode_u128_asc(value);
		for (d, a) in descending.iter().zip(ascending.iter()) {
			assert_eq!(*d, !*a, "encode_u128 and encode_u128_asc disagree for {value}");
		}
	}
}

#[test]
fn the_asc_variants_round_trip() {
	for value in [0u64, 1, 1u64 << 40, u64::MAX] {
		assert_eq!(decode_u64_asc(encode_u64_asc(value)), value);
	}
	for value in [0u128, 1, 1u128 << 100, u128::MAX] {
		assert_eq!(decode_u128_asc(encode_u128_asc(value)), value);
	}
}

#[test]
fn encode_fixed_is_descending_and_self_inverse() {
	assert_descending("encode_fixed", &[[0u8, 0], [0u8, 1], [0u8, 0xff], [1u8, 0], [0xffu8, 0xff]], |v| {
		encode_fixed(v).to_vec()
	});
	for value in [[0u8, 0], [0u8, 1], [0x12u8, 0x34], [0xffu8, 0xff]] {
		assert_eq!(decode_fixed(encode_fixed(value)), value);
	}
}

#[test]
fn extend_raw_and_extend_fixed_sort_the_same_bytes_in_opposite_directions() {
	let low = [0x00u8, 0x01];
	let high = [0x00u8, 0x02];

	assert!(raw_of(&low) < raw_of(&high), "extend_raw must preserve the input byte order");
	assert!(
		encode_fixed(low).to_vec() > encode_fixed(high).to_vec(),
		"extend_fixed must invert the input byte order"
	);
}

#[test]
fn extend_raw_writes_its_input_verbatim() {
	assert_eq!(raw_of(&[]), Vec::<u8>::new());
	assert_eq!(raw_of(&[0x00, 0x7f, 0xff]), vec![0x00, 0x7f, 0xff]);
}

#[test]
fn the_serializer_wrappers_agree_with_the_free_encoders() {
	let mut serializer = KeySerializer::new();
	serializer
		.extend_bool(true)
		.extend_u8(7u8)
		.extend_u16(7u16)
		.extend_u32(7u32)
		.extend_u64(7u64)
		.extend_u128(7u128)
		.extend_i8(-7i8)
		.extend_i16(-7i16)
		.extend_i32(-7i32)
		.extend_i64(-7i64)
		.extend_i128(-7i128)
		.extend_f32(-7.0f32)
		.extend_f64(-7.0f64)
		.extend_fixed([0x12u8, 0x34])
		.extend_bytes([0x01u8, 0x02]);

	let mut expected = vec![encode_bool(true), encode_u8(7)];
	expected.extend_from_slice(&encode_u16(7));
	expected.extend_from_slice(&encode_u32(7));
	expected.extend_from_slice(&encode_u64(7));
	expected.extend_from_slice(&encode_u128(7));
	expected.extend_from_slice(&encode_i8(-7));
	expected.extend_from_slice(&encode_i16(-7));
	expected.extend_from_slice(&encode_i32(-7));
	expected.extend_from_slice(&encode_i64(-7));
	expected.extend_from_slice(&encode_i128(-7));
	expected.extend_from_slice(&encode_f32(-7.0));
	expected.extend_from_slice(&encode_f64(-7.0));
	expected.extend_from_slice(&encode_fixed([0x12u8, 0x34]));
	expected.extend_from_slice(&bytes_of(&[0x01, 0x02]));

	assert_eq!(serializer.finish().to_vec(), expected);
}

#[test]
fn encode_bytes_is_content_descending() {
	assert_descending("encode_bytes", &[[0x01u8], [0x02u8], [0x7fu8], [0xffu8]], |v| bytes_of(&v));
	assert_descending(
		"encode_bytes",
		&[b"aaa".as_slice(), b"aab".as_slice(), b"aba".as_slice(), b"b".as_slice()],
		bytes_of,
	);
}

#[test]
fn encode_bytes_terminates_with_the_container_end_pair() {
	assert_eq!(bytes_of(&[]), vec![0xff, 0xff]);
	assert_eq!(bytes_of(&[0x01]), vec![0xfe, 0xff, 0xff]);
	assert_eq!(bytes_of(&[0xff]), vec![0x00, 0xff, 0xff]);
}

#[test]
fn encode_bytes_escapes_zero_and_never_emits_the_terminator_internally() {
	assert_eq!(bytes_of(&[0x00]), vec![0xff, 0x00, 0xff, 0xff]);

	for payload in [
		vec![0x00],
		vec![0xff],
		vec![0x00, 0xff],
		vec![0xff, 0x00],
		vec![0x00, 0x00, 0x00],
		vec![0xff, 0xff, 0xff],
	] {
		let encoded = bytes_of(&payload);
		let body = &encoded[..encoded.len() - 2];
		assert!(
			!body.windows(2).any(|pair| pair == [0xff, 0xff]),
			"payload {payload:02x?} encoded to {encoded:02x?}, whose body forges a terminator"
		);
	}
}

#[test]
fn encode_bytes_sorts_a_prefix_after_every_extension() {
	for extension in [b"a".as_slice(), b"\x00".as_slice(), b"\xff".as_slice(), b"long tail".as_slice()] {
		let mut extended = b"prefix".to_vec();
		extended.extend_from_slice(extension);
		assert!(
			bytes_of(b"prefix") > bytes_of(&extended),
			"the prefix must sort after the extension by {extension:02x?}"
		);
	}
}

#[test]
fn encode_bytes_fields_concatenate_unambiguously() {
	let mut split = bytes_of(b"a");
	split.extend_from_slice(&bytes_of(b"bc"));

	let mut shifted = bytes_of(b"ab");
	shifted.extend_from_slice(&bytes_of(b"c"));

	let mut joined = bytes_of(b"abc");
	joined.extend_from_slice(&bytes_of(b""));

	assert_ne!(split, shifted, "field boundaries must survive concatenation");
	assert_ne!(split, joined, "field boundaries must survive concatenation");
	assert_ne!(shifted, joined, "field boundaries must survive concatenation");
}

fn varint_boundary_samples() -> Vec<u128> {
	let mut samples = vec![0u128, 1];
	for shift in [7u32, 14, 21, 28, 35, 42, 49, 56] {
		samples.push((1u128 << shift) - 1);
		samples.push(1u128 << shift);
	}
	samples.push(u64::MAX as u128);
	samples.push(1u128 << 64);
	samples.push(1u128 << 120);
	samples.push(u128::MAX);
	samples.sort_unstable();
	samples.dedup();
	samples
}

#[test]
fn varint_is_descending_across_every_width_boundary() {
	let samples = varint_boundary_samples();
	assert_descending("encode_u128_varint", &samples, varint_of);
}

#[test]
fn varint_round_trips_and_consumes_exactly_its_own_bytes() {
	for value in varint_boundary_samples() {
		let encoded = varint_of(value);

		let mut exact = encoded.as_slice();
		assert_eq!(decode_u128_varint(&mut exact).unwrap(), value, "round trip failed for {value}");
		assert!(exact.is_empty(), "decoding {value} left {exact:02x?} unconsumed");

		let mut trailing = encoded.clone();
		trailing.extend_from_slice(&[0xa5, 0x5a]);
		let mut rest = trailing.as_slice();
		assert_eq!(decode_u128_varint(&mut rest).unwrap(), value);
		assert_eq!(rest, &[0xa5, 0x5a], "decoding {value} consumed past its own encoding");
	}
}

#[test]
fn varint_is_prefix_free() {
	let samples = varint_boundary_samples();
	let encoded: Vec<Vec<u8>> = samples.iter().copied().map(varint_of).collect();
	for (i, left) in encoded.iter().enumerate() {
		for (j, right) in encoded.iter().enumerate() {
			if i == j {
				continue;
			}
			assert!(
				!right.starts_with(left),
				"the encoding of {} ({:02x?}) is a prefix of the encoding of {} ({:02x?})",
				samples[i],
				left,
				samples[j],
				right
			);
		}
	}
}

#[test]
fn varint_rejects_a_truncated_encoding() {
	for value in varint_boundary_samples() {
		let encoded = varint_of(value);
		if encoded.len() < 2 {
			continue;
		}
		let truncated = &encoded[..encoded.len() - 1];
		let mut input = truncated;
		assert!(
			decode_u128_varint(&mut input).is_err(),
			"a truncated encoding of {value} ({truncated:02x?}) decoded instead of failing"
		);
	}
}

#[test]
fn a_directed_column_flips_the_encoded_order() {
	let values = [Value::Uint64(1), Value::Uint64(2), Value::Uint64(3)];

	let encode = |value: &Value, direction: SortOrder| {
		let mut row = KeySerializer::new();
		extend_value_with_direction(&mut row, value, &ValueType::Uint64, direction).unwrap();
		row.finish().to_vec()
	};

	for window in values.windows(2) {
		let (low, high) = (&window[0], &window[1]);
		assert!(
			encode(low, SortOrder::Desc) > encode(high, SortOrder::Desc),
			"Desc must keep the keycode default descending order"
		);
		assert!(
			encode(low, SortOrder::Asc) < encode(high, SortOrder::Asc),
			"Asc must invert the keycode default for a descending type"
		);
	}

	for value in &values {
		let descending = encode(value, SortOrder::Desc);
		let ascending = encode(value, SortOrder::Asc);
		assert_eq!(descending.len(), ascending.len());
		for (d, a) in descending.iter().zip(ascending.iter()) {
			assert_eq!(*d, !*a, "the two directions must be bitwise complements of each other");
		}
	}
}

fn directed(value: &Value, key_type: &ValueType, direction: SortOrder) -> Vec<u8> {
	let mut row = KeySerializer::new();
	extend_value_with_direction(&mut row, value, key_type, direction).unwrap();
	row.finish().to_vec()
}

fn directed_raw(plain: &[u8], direction: SortOrder) -> Vec<u8> {
	let mut row = KeySerializer::new();
	row.extend_raw(plain);
	if matches!(direction, SortOrder::Asc) {
		row.complement_from(0);
	}
	row.finish().to_vec()
}

fn opposite(direction: SortOrder) -> SortOrder {
	match direction {
		SortOrder::Asc => SortOrder::Desc,
		SortOrder::Desc => SortOrder::Asc,
	}
}

fn uuid_of_version(version: u8, fill: u8) -> Uuid {
	let mut bytes = [fill; 16];
	bytes[0] = 0x00;
	bytes[1] = 0xff;
	bytes[6] = (version << 4) | 0x0f;
	bytes[8] = 0x80;
	Uuid::from_bytes(bytes)
}

fn directed_samples() -> Vec<(Value, ValueType)> {
	let mut samples: Vec<Value> = vec![Value::Bool(true), Value::Bool(false)];
	for f in [f32::NEG_INFINITY, f32::MIN, -1.5, -0.0, 0.0, f32::MIN_POSITIVE, 1.5, f32::MAX, f32::INFINITY] {
		samples.push(Value::Float32(OrderedF32::try_from(f).unwrap()));
	}
	for f in [f64::NEG_INFINITY, f64::MIN, -1.5, -0.0, 0.0, f64::MIN_POSITIVE, 1.5, f64::MAX, f64::INFINITY] {
		samples.push(Value::Float64(OrderedF64::try_from(f).unwrap()));
	}
	for i in [i8::MIN, -1, 0, 1, i8::MAX] {
		samples.push(Value::Int8(i));
	}
	for i in [i16::MIN, -1, 0, 1, i16::MAX] {
		samples.push(Value::Int16(i));
	}
	for i in [i32::MIN, -1, 0, 1, i32::MAX] {
		samples.push(Value::Int32(i));
	}
	for i in [i64::MIN, -1, 0, 1, i64::MAX] {
		samples.push(Value::Int64(i));
	}
	for i in [i128::MIN, -1, 0, 1, i128::MAX] {
		samples.push(Value::Int128(i));
	}
	for u in [0, 1, u8::MAX] {
		samples.push(Value::Uint8(u));
	}
	for u in [0, 1, u16::MAX] {
		samples.push(Value::Uint16(u));
	}
	for u in [0, 1, u32::MAX] {
		samples.push(Value::Uint32(u));
	}
	for u in [0, 1, u64::MAX] {
		samples.push(Value::Uint64(u));
	}
	for u in [0, 1, u128::MAX] {
		samples.push(Value::Uint128(u));
	}
	for s in ["", "a", "ab", "a\0b\0", "\0", "\u{ff}\u{10ffff}", "caf\u{e9}"] {
		samples.push(Value::Utf8(s.to_string()));
	}
	for days in [-365_250_000, -1, 0, 19_782, 365_250_000] {
		samples.push(Value::Date(Date::from_days_since_epoch(days).unwrap()));
	}
	for nanos in [i64::MIN, -1, 0, 1_700_000_000_123_456_789, i64::MAX] {
		samples.push(Value::DateTime(DateTime::from_nanos(nanos)));
	}
	for nanos in [0, 1, 43_200_000_000_000, 86_399_999_999_999] {
		samples.push(Value::Time(Time::from_nanos_since_midnight(nanos).unwrap()));
	}
	for (months, days, nanos) in
		[(0, 0, 0), (1, 2, 3), (-1, -2, -3), (i32::MAX, i32::MAX, 1), (i32::MIN, i32::MIN, -1)]
	{
		samples.push(Value::Duration(Duration::new(months, days, nanos).unwrap()));
	}
	samples.push(Value::IdentityId(IdentityId::new(Uuid7(uuid_of_version(7, 0x11)))));
	samples.push(Value::IdentityId(IdentityId::new(Uuid7(Uuid::nil()))));
	samples.push(Value::Uuid4(Uuid4(uuid_of_version(4, 0x22))));
	samples.push(Value::Uuid4(Uuid4(Uuid::nil())));
	samples.push(Value::Uuid7(Uuid7(uuid_of_version(7, 0xff))));
	samples.push(Value::Uuid7(Uuid7(Uuid::nil())));
	for bytes in [&[][..], &[0x00][..], &[0xff][..], &[0x00, 0xff, 0x00, 0xff, 0xff, 0x00, 0x00, 0x7f][..]] {
		samples.push(Value::Blob(Blob::from_slice(bytes)));
	}
	for text in [
		"0",
		"123.45",
		"-0.001",
		"99999999999999999999999999999999999999",
		"-99999999999999999999999999999999999999",
		"1234567890123456789012345678901234567890.5",
		"-1234567890123456789012345678901234567890123456789012345678901234567890.123456",
	] {
		samples.push(Value::Decimal(Decimal::parse(text).unwrap()));
	}
	for id in [
		DictionaryEntryId::U8(0),
		DictionaryEntryId::U8(u8::MAX),
		DictionaryEntryId::U16(u16::MAX),
		DictionaryEntryId::U32(7),
		DictionaryEntryId::U64(u64::MAX),
		DictionaryEntryId::U128(u128::MAX),
	] {
		samples.push(Value::dictionary_id(id, TypeSpec::bare(ValueType::Utf8)));
		samples.push(Value::dictionary_id(id, TypeSpec::optional(ValueType::Int64)));
	}
	let mut samples: Vec<(Value, ValueType)> = samples
		.into_iter()
		.map(|value| {
			let key_type = value.get_type();
			(value, key_type)
		})
		.collect();
	for inner in [
		ValueType::Bool,
		ValueType::Int32,
		ValueType::Utf8,
		ValueType::Blob,
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
		ValueType::list_of(ValueType::Int32),
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int8), TypeSpec::optional(ValueType::Utf8)]),
		ValueType::record(vec![
			("".to_string(), TypeSpec::bare(ValueType::Date)),
			("name".to_string(), TypeSpec::optional(ValueType::list_of(ValueType::Uuid7))),
		]),
		ValueType::enum_named("color"),
	] {
		samples.push((
			Value::None {
				inner: inner.clone(),
			},
			inner,
		));
	}
	samples
}

#[test]
fn directed_values_round_trip_in_both_directions() {
	for (value, key_type) in directed_samples() {
		for direction in DIRECTIONS {
			let encoded = directed(&value, &key_type, direction);
			let mut input = encoded.as_slice();
			let decoded = read_value_with_direction(&mut input, &key_type, direction)
				.unwrap_or_else(|error| panic!("{value:?} {direction:?} failed to decode: {error}"));
			assert_eq!(decoded, value, "{direction:?} round trip changed the value");
			assert_eq!(ValueKind::of_value(&decoded), ValueKind::of_value(&value));
			assert!(input.is_empty(), "{value:?} {direction:?} left {} bytes unread", input.len());
			if let (Value::Decimal(decoded), Value::Decimal(original)) = (&decoded, &value) {
				// Decimal equality normalizes, so without this a lost scale must go unnoticed.
				assert_eq!(decoded.scale(), original.scale());
				assert_eq!(decoded.unscaled(), original.unscaled());
			}
			if let (Value::Float32(decoded), Value::Float32(original)) = (&decoded, &value) {
				assert_eq!(decoded.value().to_bits(), original.value().to_bits());
			}
			if let (Value::Float64(decoded), Value::Float64(original)) = (&decoded, &value) {
				assert_eq!(decoded.value().to_bits(), original.value().to_bits());
			}
		}
	}
}

#[test]
fn directed_decimal_has_one_key_and_reads_back_at_the_key_type() {
	// scales that differ only by trailing zeros must share one key, otherwise one decimal has two keys.
	let key_type = ValueType::decimal(Precision::new(10), Scale::new(4));
	let spellings = [(-12_345i128, 2u8), (-1_234_500, 4), (-123_450_000, 6)];
	for direction in DIRECTIONS {
		let mut keys = Vec::new();
		for (unscaled, scale) in spellings {
			let decimal = Decimal::from_parts(I256::new(unscaled), scale, Precision::new(10)).unwrap();
			let mut row = KeySerializer::new();
			extend_value_with_direction(&mut row, &Value::Decimal(decimal), &key_type, direction).unwrap();
			row.extend_u8(0xabu8);
			keys.push(row.finish().to_vec());
		}
		assert!(keys.windows(2).all(|pair| pair[0] == pair[1]), "{direction:?} wrote {keys:?}");

		let mut input = keys[0].as_slice();
		let decoded = read_value_with_direction(&mut input, &key_type, direction).unwrap();
		let Value::Decimal(decoded) = decoded else {
			panic!("{direction:?} decoded to {decoded:?}");
		};
		// the key carries no precision or scale, so both must come from the key type.
		assert_eq!(decoded.unscaled(), I256::new(-1_234_500));
		assert_eq!(decoded.scale(), 4);
		assert_eq!(decoded.precision(), Precision::new(10));
		// the reader must never run past the terminator into the next key part.
		assert_eq!(input, &[encode_u8(0xab)]);
	}
}

#[test]
fn directed_values_written_back_to_back_read_in_order() {
	let samples = directed_samples();
	for offset in 0..2 {
		let mut row = KeySerializer::new();
		for (index, (value, key_type)) in samples.iter().enumerate() {
			extend_value_with_direction(&mut row, value, key_type, DIRECTIONS[(index + offset) % 2])
				.unwrap();
		}
		let encoded = row.finish().to_vec();
		let mut input = encoded.as_slice();
		for (index, (value, key_type)) in samples.iter().enumerate() {
			let decoded = read_value_with_direction(&mut input, key_type, DIRECTIONS[(index + offset) % 2])
				.unwrap();
			assert_eq!(&decoded, value, "value {index} came back out of order");
		}
		assert!(input.is_empty(), "{} bytes left after the last value", input.len());
	}
}

#[test]
fn directed_key_bytes_order_as_the_direction_promises() {
	let ints: Vec<Value> = [i64::MIN, -1, 0, 1, i64::MAX].into_iter().map(Value::Int64).collect();
	let strings: Vec<Value> =
		["", "a", "a\0", "ab", "abc", "b"].into_iter().map(|s| Value::Utf8(s.to_string())).collect();
	let dates: Vec<Value> = [-365_250_000, -1, 0, 1, 365_250_000]
		.into_iter()
		.map(|days| Value::Date(Date::from_days_since_epoch(days).unwrap()))
		.collect();
	for ascending in [ints, strings, dates] {
		let key_type = ascending[0].get_type();
		for window in ascending.windows(2) {
			let (low, high) = (&window[0], &window[1]);
			assert!(
				directed(low, &key_type, SortOrder::Desc) > directed(high, &key_type, SortOrder::Desc),
				"Desc must sort {low:?} after {high:?}"
			);
			assert!(
				directed(low, &key_type, SortOrder::Asc) < directed(high, &key_type, SortOrder::Asc),
				"Asc must sort {low:?} before {high:?}"
			);
		}
	}
}

#[test]
fn directed_none_sorts_before_every_present_value_in_desc() {
	for (value, key_type) in directed_samples() {
		if matches!(value, Value::None { .. }) {
			continue;
		}
		let none = directed(
			&Value::None {
				inner: key_type.clone(),
			},
			&key_type,
			SortOrder::Desc,
		);
		let present = directed(&value, &key_type, SortOrder::Desc);
		assert!(none < present, "a none of {key_type} must sort before {value:?} in Desc key bytes");
	}
}

#[test]
fn directed_read_rejects_every_truncated_encoding() {
	for (value, key_type) in directed_samples() {
		for direction in DIRECTIONS {
			let encoded = directed(&value, &key_type, direction);
			for cut in 0..encoded.len() {
				let mut input = &encoded[..cut];
				assert!(
					read_value_with_direction(&mut input, &key_type, direction).is_err(),
					"{value:?} {direction:?} cut to {cut} of {} bytes decoded instead of failing",
					encoded.len()
				);
				assert_eq!(input.len(), cut, "a failed read must never advance the input");
			}
		}
	}
}

#[test]
fn directed_read_rejects_the_opposite_direction() {
	for (value, key_type) in directed_samples() {
		for direction in DIRECTIONS {
			let encoded = directed(&value, &key_type, direction);
			let mut input = encoded.as_slice();
			// a reader that ignores the direction must never hand back a value from complemented bytes.
			assert!(
				read_value_with_direction(&mut input, &key_type, opposite(direction)).is_err(),
				"{value:?} written {direction:?} decoded in the opposite direction"
			);
		}
	}
}

#[test]
fn directed_read_rejects_malformed_input() {
	let mut nan32 = vec![ValueKind::Float32.byte()];
	nan32.extend_from_slice(&encode_f32(f32::NAN));
	let mut nan64 = vec![ValueKind::Float64.byte()];
	nan64.extend_from_slice(&encode_f64(f64::NAN));
	let mut short_uuid = vec![ValueKind::Uuid4.byte()];
	encode_bytes(&[0x11; 15], &mut short_uuid);
	let mut uuid7_as_uuid4 = vec![ValueKind::Uuid4.byte()];
	encode_bytes(uuid_of_version(7, 0x11).as_bytes(), &mut uuid7_as_uuid4);
	let mut uuid4_as_uuid7 = vec![ValueKind::Uuid7.byte()];
	encode_bytes(uuid_of_version(4, 0x11).as_bytes(), &mut uuid4_as_uuid7);
	let mut uuid4_as_identity = vec![ValueKind::IdentityId.byte()];
	encode_bytes(uuid_of_version(4, 0x11).as_bytes(), &mut uuid4_as_identity);
	let mut bad_utf8 = vec![ValueKind::Utf8.byte()];
	encode_bytes(&[0xc3, 0x28], &mut bad_utf8);
	let mut bad_date = vec![ValueKind::Date.byte()];
	bad_date.extend_from_slice(&encode_i32(i32::MAX));
	let mut bad_time = vec![ValueKind::Time.byte()];
	bad_time.extend_from_slice(&encode_u64(u64::MAX));
	let positive_decimal = |digits: &[u8]| {
		let mut bytes = vec![ValueKind::Decimal.byte(), !DECIMAL_POSITIVE];
		bytes.extend(((digits.len() as u16) ^ DECIMAL_EXPONENT_BIAS).to_be_bytes().map(|byte| !byte));
		bytes.extend(digits.iter().map(|digit| !(digit + 1)));
		bytes.push(!DECIMAL_TERMINATOR);
		bytes
	};

	let cases: Vec<(&str, Vec<u8>)> = vec![
		("kind byte past the last kind", vec![0x20]),
		("kind byte with the optional bit", vec![0x40 | ValueKind::Bool.byte(), encode_bool(true)]),
		("bool byte 0x02", vec![ValueKind::Bool.byte(), 0x02]),
		("float32 nan", nan32),
		("float64 nan", nan64),
		("escape 0xff 0x01", vec![ValueKind::Blob.byte(), 0xff, 0x01, 0xff, 0xff]),
		("15 byte uuid", short_uuid),
		("uuid7 under the uuid4 kind", uuid7_as_uuid4),
		("uuid4 under the uuid7 kind", uuid4_as_uuid7),
		("uuid4 under the identity kind", uuid4_as_identity),
		("invalid utf8", bad_utf8),
		("date out of range", bad_date),
		("time out of range", bad_time),
		("decimal leading zero digit", positive_decimal(&[0, 5])),
		("decimal trailing zero digit", positive_decimal(&[5, 0])),
		("decimal without digits", positive_decimal(&[])),
		("decimal digit byte 11", positive_decimal(&[10])),
		("decimal sign byte 0x07", vec![ValueKind::Decimal.byte(), !0x07]),
		(
			"dictionary id width 5",
			vec![ValueKind::DictionaryId.byte(), ValueKind::Utf8.byte(), 0x05, encode_u8(1)],
		),
		(
			"none of a digest type",
			vec![ValueKind::None.byte(), ValueKind::Digest.byte(), ValueKind::Float64.byte(), 16, 39, 0, 0],
		),
		("none of the none kind", vec![ValueKind::None.byte(), ValueKind::None.byte()]),
		("none of an unknown type", vec![ValueKind::None.byte(), 0x3f]),
		("any kind", vec![ValueKind::Any.byte(), ValueKind::Bool.byte(), encode_bool(true)]),
		("type kind", vec![ValueKind::Type.byte(), ValueKind::Bool.byte()]),
		("digest kind", vec![ValueKind::Digest.byte(), 0x00]),
	];
	for (label, plain) in cases {
		for direction in DIRECTIONS {
			let encoded = directed_raw(&plain, direction);
			let mut input = encoded.as_slice();
			assert!(
				read_value_with_direction(&mut input, &ValueType::Utf8, direction).is_err(),
				"{label} decoded in {direction:?} instead of failing"
			);
			assert_eq!(input, encoded.as_slice(), "{label}: a failed read must never advance the input");
		}
	}
}

#[test]
fn directed_enum_and_record_round_trip() {
	// records are read by field count, so a field name starting with the escape byte must never end the record
	// early.
	let element = TypeSpec::bare(ValueType::Int32);
	let fields = vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))];
	let record = Value::record(vec![("a".to_string(), Value::Int32(1))], fields.clone());
	let record_spec = TypeSpec::bare(ValueType::record(fields));
	let escaped_fields = vec![("\0a".to_string(), TypeSpec::bare(ValueType::Int32))];
	let escaped = Value::record(vec![("\0a".to_string(), Value::Int32(2))], escaped_fields);
	let values = [
		Value::enum_variant(EnumVariant::new("color", "red")),
		record.clone(),
		Value::list(vec![record.clone()], record_spec.clone()),
		Value::tuple(vec![Value::Int32(1), record], vec![element, record_spec]),
		escaped,
	];
	for value in values {
		let key_type = value.get_type();
		for direction in DIRECTIONS {
			let mut encoded = directed(&value, &key_type, direction);
			encoded.push(0xab);
			let mut input = encoded.as_slice();
			let decoded = read_value_with_direction(&mut input, &key_type, direction)
				.unwrap_or_else(|error| panic!("{value:?} failed in {direction:?}: {error}"));
			assert_eq!(decoded, value, "{direction:?}");
			assert_eq!(input, &[0xab], "{value:?} in {direction:?} must stop at its own end");
		}
	}
}

#[test]
fn directed_read_rejects_a_none_whose_inner_type_cannot_be_written_back() {
	// A none of type any must never decode, otherwise the value read does not encode back to the bytes it came
	// from.
	let cases = [(SortOrder::Desc, [0x00, 0x18]), (SortOrder::Asc, [0xff, 0xe7])];
	for (direction, bytes) in cases {
		let mut input = bytes.as_slice();
		assert!(
			read_value_with_direction(&mut input, &ValueType::Int32, direction).is_err(),
			"{bytes:02x?} must never decode in {direction:?}"
		);
		assert_eq!(input, bytes.as_slice());
	}
}

#[test]
fn directed_read_rejects_bytes_the_encoder_never_writes() {
	// Non-canonical bytes must never decode, otherwise two different keys hold one value.
	let duration =
		[0x12, 0x17, 0x0b, 0xb1, 0x0b, 0x0b, 0x0b, 0x0b, 0x0b, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01];
	let mut input = duration.as_slice();
	assert!(read_value_with_direction(&mut input, &ValueType::Duration, SortOrder::Desc).is_err());
	assert_eq!(input, duration.as_slice());

	for direction in DIRECTIONS {
		let zero = directed(&Value::float64(0.0), &ValueType::Float64, direction);
		let split = zero.len() - 8;
		let bits = u64::from_be_bytes(zero[split..].try_into().unwrap());
		let refused = [bits.wrapping_sub(1), bits.wrapping_add(1)]
			.into_iter()
			.filter(|neighbour| {
				let mut bytes = zero[..split].to_vec();
				bytes.extend_from_slice(&neighbour.to_be_bytes());
				let mut input = bytes.as_slice();
				read_value_with_direction(&mut input, &ValueType::Float64, direction).is_err()
			})
			.count();
		assert_eq!(refused, 1, "the negative zero next to zero must never decode in {direction:?}");

		let none = directed(&Value::none_of(ValueType::Int32), &ValueType::Int32, direction);
		let mut input = none.as_slice();
		assert!(
			read_value_with_direction(&mut input, &ValueType::Int64, direction).is_err(),
			"a none of another type must never decode in {direction:?}"
		);
	}
}

#[test]
fn directed_lists_and_tuples_round_trip_in_both_directions() {
	let int = TypeSpec::bare(ValueType::Int32);
	let text = TypeSpec::bare(ValueType::Utf8);
	let inner = Value::list(vec![Value::Int32(-1), Value::Int32(i32::MAX)], int.clone());
	let inner_spec = TypeSpec::bare(inner.get_type());
	let samples = [
		Value::list(vec![], int.clone()),
		Value::list(vec![Value::Int32(1), Value::Int32(2)], int.clone()),
		Value::list(vec![Value::Utf8("\0".to_string()), Value::Utf8(String::new())], text.clone()),
		Value::list(vec![inner.clone(), Value::list(vec![], int.clone())], inner_spec.clone()),
		Value::tuple(vec![], vec![]),
		Value::tuple(vec![Value::Int32(7), Value::Utf8("a".to_string()), inner], vec![int, text, inner_spec]),
	];
	for value in samples {
		let key_type = value.get_type();
		for direction in DIRECTIONS {
			let mut encoded = directed(&value, &key_type, direction);
			encoded.extend(directed(&Value::Int32(9), &ValueType::Int32, direction));
			let mut input = encoded.as_slice();
			let decoded = read_value_with_direction(&mut input, &key_type, direction)
				.unwrap_or_else(|error| panic!("{value:?} {direction:?} failed to decode: {error}"));
			// the reader must stop exactly at the end byte, otherwise it eats the value that follows.
			assert_eq!(decoded, value);
			assert_eq!(decoded.get_type(), key_type);
			let next = read_value_with_direction(&mut input, &ValueType::Int32, direction).unwrap();
			assert_eq!(next, Value::Int32(9));
			assert!(input.is_empty());
		}
	}
}

fn read_whole(bytes: &[u8], key_type: &ValueType, direction: SortOrder) -> Result<Value, ValueError> {
	// one value must use the whole slice, otherwise a corrupt key decodes to a wrong value.
	let mut input = bytes;
	let value = read_value_with_direction(&mut input, key_type, direction)?;
	if !input.is_empty() {
		return Err(ValueError::from(TypeError::SerdeKeycode {
			message: format!("{} trailing bytes after key value", input.len()),
		}));
	}
	Ok(value)
}

fn key_type_of(value: &Value) -> ValueType {
	value.get_type()
}

fn encode_directed(value: &Value, direction: SortOrder) -> Vec<u8> {
	let mut row = KeySerializer::new();
	extend_value_with_direction(&mut row, value, &key_type_of(value), direction)
		.unwrap_or_else(|error| panic!("encoding {value:?} {direction:?} failed: {error}"));
	row.finish().to_vec()
}

fn decimal(text: &str) -> Value {
	Value::Decimal(Decimal::parse(text).unwrap())
}

fn uuid4(seed: u8) -> Uuid4 {
	Uuid4::from(Builder::from_random_bytes([seed; 16]).into_uuid())
}

fn uuid7(millis: u64, seed: u8) -> Uuid7 {
	Uuid7::from(Builder::from_unix_timestamp_millis(millis, &[seed; 10]).into_uuid())
}

fn list_of(ty: ValueType, items: Vec<Value>) -> Value {
	Value::list(items, TypeSpec::bare(ty))
}

fn scalar_samples() -> Vec<Vec<Value>> {
	vec![
		vec![Value::Bool(false), Value::Bool(true)],
		vec![
			Value::float32(f32::NEG_INFINITY),
			Value::float32(f32::MIN),
			Value::float32(-1.5f32),
			Value::float32(-f32::MIN_POSITIVE),
			Value::float32(-0.0f32),
			Value::float32(0.0f32),
			Value::float32(f32::MIN_POSITIVE),
			Value::float32(1.5f32),
			Value::float32(f32::MAX),
			Value::float32(f32::INFINITY),
		],
		vec![
			Value::float64(f64::NEG_INFINITY),
			Value::float64(f64::MIN),
			Value::float64(-1.5),
			Value::float64(-f64::MIN_POSITIVE),
			Value::float64(-0.0),
			Value::float64(0.0),
			Value::float64(f64::MIN_POSITIVE),
			Value::float64(1.5),
			Value::float64(f64::MAX),
			Value::float64(f64::INFINITY),
		],
		vec![Value::Int8(i8::MIN), Value::Int8(-1), Value::Int8(0), Value::Int8(1), Value::Int8(i8::MAX)],
		vec![
			Value::Int16(i16::MIN),
			Value::Int16(-1),
			Value::Int16(0),
			Value::Int16(1),
			Value::Int16(i16::MAX),
		],
		vec![
			Value::Int32(i32::MIN),
			Value::Int32(-1),
			Value::Int32(0),
			Value::Int32(1),
			Value::Int32(i32::MAX),
		],
		vec![
			Value::Int64(i64::MIN),
			Value::Int64(-1),
			Value::Int64(0),
			Value::Int64(1),
			Value::Int64(i64::MAX),
		],
		vec![
			Value::Int128(i128::MIN),
			Value::Int128(-1),
			Value::Int128(0),
			Value::Int128(1),
			Value::Int128(i128::MAX),
		],
		vec![Value::Uint8(0), Value::Uint8(1), Value::Uint8(0x80), Value::Uint8(u8::MAX)],
		vec![Value::Uint16(0), Value::Uint16(1), Value::Uint16(0x0100), Value::Uint16(u16::MAX)],
		vec![Value::Uint32(0), Value::Uint32(1), Value::Uint32(0x0001_0000), Value::Uint32(u32::MAX)],
		vec![Value::Uint64(0), Value::Uint64(1), Value::Uint64(1 << 40), Value::Uint64(u64::MAX)],
		vec![Value::Uint128(0), Value::Uint128(1), Value::Uint128(1 << 100), Value::Uint128(u128::MAX)],
		vec![
			Value::utf8(""),
			Value::utf8("\0"),
			Value::utf8("a"),
			Value::utf8("a\0"),
			Value::utf8("a\0b"),
			Value::utf8("ab"),
			Value::utf8("b"),
			Value::utf8("\u{f6}\u{20ac}"),
		],
		vec![
			Value::Blob(Blob::new(vec![])),
			Value::Blob(Blob::new(vec![0x00])),
			Value::Blob(Blob::new(vec![0x00, 0xff, 0x00])),
			Value::Blob(Blob::new(vec![0x01])),
			Value::Blob(Blob::new(vec![0xff])),
			Value::Blob(Blob::new(vec![0xff, 0xff])),
		],
		vec![
			decimal("-99999999999999999999999999999999999999999.5"),
			decimal("-1.5"),
			decimal("-0.25"),
			decimal("0"),
			decimal("0.001"),
			decimal("1.5"),
			decimal("1.50"),
			decimal("2"),
			decimal("10"),
			decimal("123.4500"),
			decimal("99999999999999999999999999999999999999999.5"),
		],
		vec![
			Value::Date(Date::from_days_since_epoch(-365_250_000).unwrap()),
			Value::Date(Date::from_days_since_epoch(-1).unwrap()),
			Value::Date(Date::from_days_since_epoch(0).unwrap()),
			Value::Date(Date::from_days_since_epoch(365_250_000).unwrap()),
		],
		vec![
			Value::DateTime(DateTime::from_nanos(i64::MIN)),
			Value::DateTime(DateTime::from_nanos(-1)),
			Value::DateTime(DateTime::from_nanos(0)),
			Value::DateTime(DateTime::from_nanos(i64::MAX)),
		],
		vec![
			Value::Time(Time::from_nanos_since_midnight(0).unwrap()),
			Value::Time(Time::from_nanos_since_midnight(1).unwrap()),
			Value::Time(Time::new(23, 59, 59, 999_999_999).unwrap()),
		],
		vec![
			Value::Duration(Duration::new(-1, -2, -3).unwrap()),
			Value::Duration(Duration::new(0, 0, -1).unwrap()),
			Value::Duration(Duration::new(0, 0, 0).unwrap()),
			Value::Duration(Duration::new(0, 0, 1).unwrap()),
			Value::Duration(Duration::new(0, 1, 0).unwrap()),
			Value::Duration(Duration::new(1, 0, 0).unwrap()),
		],
		vec![
			Value::IdentityId(IdentityId::anonymous()),
			Value::IdentityId(IdentityId::root()),
			Value::IdentityId(IdentityId::system()),
			Value::IdentityId(IdentityId::new(uuid7(1, 0x00))),
			Value::IdentityId(IdentityId::new(uuid7(u64::from(u32::MAX), 0xff))),
		],
		vec![Value::Uuid4(uuid4(0x00)), Value::Uuid4(uuid4(0x01)), Value::Uuid4(uuid4(0xff))],
		vec![Value::Uuid7(uuid7(0, 0x00)), Value::Uuid7(uuid7(1, 0x00)), Value::Uuid7(uuid7(1, 0xff))],
		vec![
			Value::dictionary_id(DictionaryEntryId::U8(0), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U8(u8::MAX), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U16(3), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U16(u16::MAX), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U32(7), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U32(u32::MAX), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U64(0), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U64(1 << 40), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U128(0), TypeSpec::bare(ValueType::Utf8)),
			Value::dictionary_id(DictionaryEntryId::U128(u128::MAX), TypeSpec::bare(ValueType::Utf8)),
		],
		vec![
			Value::enum_variant(EnumVariant::new("color", "")),
			Value::enum_variant(EnumVariant::new("color", "blue")),
			Value::enum_variant(EnumVariant::new("color", "blue\0")),
			Value::enum_variant(EnumVariant::new("color", "red")),
		],
	]
}

fn container_samples() -> Vec<Value> {
	let int_list = ValueType::list(TypeSpec::bare(ValueType::Int32));
	let point = vec![
		("x".to_string(), TypeSpec::bare(ValueType::Int32)),
		("".to_string(), TypeSpec::optional(ValueType::Utf8)),
	];
	vec![
		list_of(ValueType::Int32, vec![]),
		list_of(ValueType::Int32, vec![Value::Int32(i32::MIN), Value::Int32(0), Value::Int32(i32::MAX)]),
		list_of(ValueType::Utf8, vec![Value::utf8(""), Value::utf8("\0"), Value::none_of(ValueType::Utf8)]),
		list_of(
			int_list,
			vec![list_of(ValueType::Int32, vec![]), list_of(ValueType::Int32, vec![Value::Int32(-1)])],
		),
		Value::tuple(vec![], vec![]),
		Value::tuple(
			vec![Value::Bool(true), Value::utf8(""), decimal("-1.5")],
			vec![
				TypeSpec::bare(ValueType::Bool),
				TypeSpec::bare(ValueType::Utf8),
				TypeSpec::bare(ValueType::DECIMAL),
			],
		),
		Value::record(
			vec![("x".to_string(), Value::Int32(-7)), ("".to_string(), Value::none_of(ValueType::Utf8))],
			point.clone(),
		),
		Value::record(
			vec![
				(
					"inner".to_string(),
					Value::record(
						vec![
							("x".to_string(), Value::Int32(1)),
							("".to_string(), Value::utf8("y")),
						],
						point.clone(),
					),
				),
				(
					"tags".to_string(),
					list_of(ValueType::Blob, vec![Value::Blob(Blob::new(vec![0x00]))]),
				),
			],
			vec![
				("inner".to_string(), TypeSpec::bare(ValueType::record(point))),
				("tags".to_string(), TypeSpec::bare(ValueType::list(TypeSpec::bare(ValueType::Blob)))),
			],
		),
	]
}

fn none_samples() -> Vec<Value> {
	vec![
		Value::none_of(ValueType::Int32),
		Value::none_of(ValueType::Utf8),
		Value::none_of(ValueType::DECIMAL),
		Value::none_of(ValueType::list(TypeSpec::bare(ValueType::Int32))),
		Value::none_of(ValueType::enum_named("color")),
		Value::float64(f64::NAN),
		Value::float32(f32::NAN),
	]
}

#[test]
fn read_value_with_direction_round_trips_every_key_kind() {
	// a decode that is not the exact inverse would make a min/max index return a different value than it stored
	let mut values: Vec<Value> = scalar_samples().into_iter().flatten().collect();
	values.extend(container_samples());
	values.extend(none_samples());
	let mut failures = Vec::new();
	for value in &values {
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let bytes = encode_directed(value, direction);
			match read_whole(&bytes, &key_type_of(value), direction) {
				Ok(decoded) if decoded == *value && decoded.get_type() == value.get_type() => {}
				Ok(decoded) => failures.push(format!(
					"{direction:?} {value:?} ({}) decoded to {decoded:?} ({})",
					value.get_type(),
					decoded.get_type()
				)),
				Err(error) => failures.push(format!("{direction:?} {value:?} failed: {error}")),
			}
		}
	}
	assert!(failures.is_empty(), "round trip failures:\n{}", failures.join("\n"));
}

#[test]
fn read_value_with_direction_rejects_the_wrong_direction() {
	// decoding with the wrong direction must never hand back the stored value as if it were correct
	let values = [
		Value::Int32(5),
		Value::utf8("a"),
		Value::none_of(ValueType::Int32),
		Value::none(),
		decimal("1.5"),
		decimal("0"),
		list_of(ValueType::Int32, vec![Value::Int32(1)]),
		Value::enum_variant(EnumVariant::new("color", "red")),
	];
	for value in &values {
		for (written, read) in [(SortOrder::Asc, SortOrder::Desc), (SortOrder::Desc, SortOrder::Asc)] {
			let bytes = encode_directed(value, written);
			match read_whole(&bytes, &key_type_of(value), read) {
				Err(_) => {}
				Ok(decoded) => assert_ne!(
					decoded, *value,
					"{written:?} bytes read as {read:?} gave back the original {value:?}"
				),
			}
		}
	}
}

#[test]
fn directed_read_rejects_a_container_without_its_end_byte() {
	let value = Value::list(vec![Value::Int32(1)], TypeSpec::bare(ValueType::Int32));
	let key_type = value.get_type();
	for direction in DIRECTIONS {
		let encoded = directed(&value, &key_type, direction);
		let mut input = &encoded[..encoded.len() - 1];
		// a missing end byte must fail, never return the items read so far.
		assert!(read_value_with_direction(&mut input, &key_type, direction).is_err());
	}
}

#[test]
fn directed_read_rejects_a_key_type_whose_complement_is_undecidable() {
	for direction in DIRECTIONS {
		let present = directed(&Value::Int32(1), &ValueType::Any, direction);
		let none = directed(&Value::none(), &ValueType::Any, direction);
		// a none and a present value must be complemented oppositely here, otherwise an any key type would be
		// readable.
		assert_eq!(present[0] >= 0x80, none[0] < 0x80);
		for encoded in [present, none] {
			let mut input = encoded.as_slice();
			assert!(read_value_with_direction(&mut input, &ValueType::Any, direction).is_err());
			assert_eq!(input, encoded.as_slice());
		}
	}
}

#[test]
fn read_value_with_direction_rejects_truncated_and_trailing_bytes() {
	// a value must consume exactly its own bytes, otherwise a corrupt key decodes to a wrong value
	let value = list_of(ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)]);
	let bytes = encode_directed(&value, SortOrder::Asc);
	for len in 0..bytes.len() {
		assert!(
			read_whole(&bytes[..len], &key_type_of(&value), SortOrder::Asc).is_err(),
			"a truncation to {len} bytes decoded"
		);
	}
	let mut trailing = bytes.clone();
	trailing.push(bytes[0]);
	assert!(read_whole(&trailing, &key_type_of(&value), SortOrder::Asc).is_err());
}

#[test]
fn read_value_with_direction_rejects_an_enum_without_its_enum_type() {
	// the variant name alone cannot rebuild the enum, so a non-enum key type must fail instead of guessing
	let value = Value::enum_variant(EnumVariant::new("color", "red"));
	let bytes = encode_directed(&value, SortOrder::Asc);
	assert!(read_whole(&bytes, &ValueType::Utf8, SortOrder::Asc).is_err());
}

fn dictionary_width(value: &Value) -> u8 {
	match value {
		Value::DictionaryId(DictionaryEntryId::U8(_), _) => 0,
		Value::DictionaryId(DictionaryEntryId::U16(_), _) => 1,
		Value::DictionaryId(DictionaryEntryId::U32(_), _) => 2,
		Value::DictionaryId(DictionaryEntryId::U64(_), _) => 3,
		Value::DictionaryId(DictionaryEntryId::U128(_), _) => 4,
		other => panic!("{other:?} is not a dictionary id"),
	}
}

fn order_mismatches(group: &[Value]) -> Vec<String> {
	let mut mismatches = Vec::new();
	for a in group {
		for b in group {
			let expected = a.cmp(b);
			let asc = encode_directed(a, SortOrder::Asc).cmp(&encode_directed(b, SortOrder::Asc));
			let desc = encode_directed(a, SortOrder::Desc).cmp(&encode_directed(b, SortOrder::Desc));
			if asc != expected || desc != expected.reverse() {
				mismatches.push(format!(
					"{}: a={a:?} b={b:?} Value::cmp={expected:?} asc keys={asc:?} desc keys={desc:?}",
					a.get_type()
				));
			}
		}
	}
	mismatches
}

#[test]
fn keycode_order_matches_value_cmp_for_scalars_and_none() {
	// a min/max index reads the first key as the extreme, so key order must equal Value::cmp in both directions
	// a dictionary has one id width, so dictionary ids are only compared within the same width
	let mut groups = Vec::new();
	for group in scalar_samples() {
		if matches!(group[0], Value::DictionaryId(..)) {
			for width in 0..5u8 {
				groups.push(group
					.iter()
					.filter(|value| dictionary_width(value) == width)
					.cloned()
					.collect::<Vec<_>>());
			}
		} else {
			groups.push(group);
		}
	}
	let mut mismatches = Vec::new();
	for mut group in groups {
		assert!(group.len() >= 2, "an order group needs two values: {group:?}");
		let key_type = key_type_of(&group[0]);
		group.push(Value::none_of(key_type));
		mismatches.extend(order_mismatches(&group));
	}
	assert!(mismatches.is_empty(), "{} order mismatches:\n{}", mismatches.len(), mismatches.join("\n"));
}

#[test]
fn container_keys_round_trip_in_both_directions() {
	// Value::cmp defines no container order, so the contract is only that decoding returns exactly what was encoded
	let int = TypeSpec::bare(ValueType::Int32);
	let int_list = ValueType::list(int);
	let money = ValueType::decimal(Precision::new(5), Scale::new(2));
	let unnamed = vec![
		("".to_string(), TypeSpec::bare(ValueType::Utf8)),
		("n".to_string(), TypeSpec::bare(int_list.clone())),
	];
	let values = vec![
		list_of(ValueType::Int32, vec![]),
		list_of(
			int_list.clone(),
			vec![list_of(ValueType::Int32, vec![]), list_of(ValueType::Int32, vec![Value::Int32(0)])],
		),
		list_of(
			ValueType::list(TypeSpec::bare(int_list.clone())),
			vec![list_of(int_list.clone(), vec![list_of(ValueType::Int32, vec![Value::Int32(i32::MIN)])])],
		),
		list_of(
			ValueType::Utf8,
			vec![Value::none_of(ValueType::Utf8), Value::utf8(""), Value::none_of(ValueType::Utf8)],
		),
		list_of(money.clone(), vec![decimal("1.50"), decimal("-0.25"), decimal("0.00")]),
		Value::tuple(vec![], vec![]),
		Value::tuple(
			vec![
				Value::tuple(vec![], vec![]),
				list_of(ValueType::Int32, vec![]),
				Value::none_of(ValueType::Int32),
			],
			vec![
				TypeSpec::bare(ValueType::tuple(vec![])),
				TypeSpec::bare(int_list),
				TypeSpec::optional(ValueType::Int32),
			],
		),
		Value::record(vec![], vec![]),
		Value::record(
			vec![("".to_string(), Value::utf8("")), ("n".to_string(), list_of(ValueType::Int32, vec![]))],
			unnamed.clone(),
		),
		Value::record(
			vec![
				(
					"".to_string(),
					Value::record(
						vec![
							("".to_string(), Value::utf8("\0")),
							(
								"n".to_string(),
								list_of(ValueType::Int32, vec![Value::Int32(-1)]),
							),
						],
						unnamed.clone(),
					),
				),
				(
					"t".to_string(),
					Value::tuple(vec![decimal("-1.5")], vec![TypeSpec::bare(money.clone())]),
				),
			],
			vec![
				("".to_string(), TypeSpec::bare(ValueType::record(unnamed))),
				("t".to_string(), TypeSpec::bare(ValueType::tuple(vec![TypeSpec::bare(money)]))),
			],
		),
	];
	for value in &values {
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let bytes = encode_directed(value, direction);
			let decoded = read_whole(&bytes, &key_type_of(value), direction)
				.unwrap_or_else(|error| panic!("{direction:?} {value:?} failed: {error}"));
			assert_eq!(decoded, *value, "{direction:?}");
			assert_eq!(decoded.get_type(), value.get_type(), "{direction:?} {value:?}");
		}
	}
}

fn keycode_error_code() -> String {
	ValueError::from(TypeError::SerdeKeycode {
		message: String::new(),
	})
	.0
	.code
}

fn assert_keycode_error(bytes: &[u8], key_type: &ValueType, direction: SortOrder) {
	match read_whole(bytes, key_type, direction) {
		Ok(value) => panic!("{bytes:02x?} as {key_type} decoded to {value:?} instead of failing"),
		Err(error) => assert_eq!(error.0.code, keycode_error_code(), "{bytes:02x?}: {error}"),
	}
}

fn decimal_parts(value: &Value) -> (I256, u8, u8) {
	match value {
		Value::Decimal(d) => (d.unscaled(), d.scale(), d.precision().value()),
		other => panic!("{other:?} is not a decimal"),
	}
}

fn decimal_edge_samples() -> Vec<Value> {
	let nines = "9".repeat(76);
	[
		"0".to_string(),
		"0.00".to_string(),
		"1".to_string(),
		"-1".to_string(),
		"0.1".to_string(),
		"-0.1".to_string(),
		"1.5".to_string(),
		"-1.5".to_string(),
		"1.50".to_string(),
		"1.05".to_string(),
		"-1.05".to_string(),
		"100.001".to_string(),
		"-100.001".to_string(),
		"1000".to_string(),
		"-1000".to_string(),
		"0.001".to_string(),
		"-0.000123".to_string(),
		nines.clone(),
		format!("-{nines}"),
		format!("1{}", "0".repeat(75)),
		format!("-1{}", "0".repeat(75)),
		format!("0.{}1", "0".repeat(75)),
		format!("-0.{}1", "0".repeat(75)),
		format!("0.{nines}"),
		format!("-0.{nines}"),
		format!("{}.{}", "9".repeat(38), "9".repeat(38)),
	]
	.iter()
	.map(|text| decimal(text))
	.collect()
}

#[test]
fn decimal_keys_round_trip_exactly_at_the_key_type_scale_in_both_directions() {
	// the precision and scale come from the key type, so a column-typed decode must restore the value bit for bit
	for value in decimal_edge_samples() {
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let bytes = encode_directed(&value, direction);
			let decoded = read_whole(&bytes, &key_type_of(&value), direction)
				.unwrap_or_else(|error| panic!("{direction:?} {value:?} failed: {error}"));
			assert_eq!(decimal_parts(&decoded), decimal_parts(&value), "{direction:?} {value:?}");
		}
	}
}

#[test]
fn decimal_keys_rescale_to_a_wider_column_scale() {
	// a key holds no scale, so the column scale must be applied exactly, padding with zeros
	let column = ValueType::decimal(Precision::new(10), Scale::new(4));
	for (text, unscaled) in [("1.5", 15_000), ("-0.25", -2_500), ("0", 0), ("12", 120_000)] {
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let bytes = encode_directed(&decimal(text), direction);
			let decoded = read_whole(&bytes, &column, direction).unwrap();
			assert_eq!(decimal_parts(&decoded), (I256::new(unscaled), 4, 10), "{text} {direction:?}");
		}
	}
}

#[test]
fn decimals_nested_in_containers_take_the_element_scale() {
	// a nested decimal has no key type of its own, so the declared element type must set its scale
	let money = ValueType::decimal(Precision::new(5), Scale::new(2));
	let list = list_of(money, vec![decimal("1.5"), decimal("-3")]);
	let bytes = encode_directed(&list, SortOrder::Asc);
	match read_whole(&bytes, &key_type_of(&list), SortOrder::Asc).unwrap() {
		Value::List(items, _) => {
			assert_eq!(decimal_parts(&items[0]), (I256::new(150), 2, 5));
			assert_eq!(decimal_parts(&items[1]), (I256::new(-300), 2, 5));
		}
		other => panic!("{other:?} is not a list"),
	}
}

#[test]
fn decimal_key_layout_is_pinned() {
	// stored keys outlive the code, so the sign byte, biased exponent and digit bytes must never drift
	let asc = |text: &str| encode_directed(&decimal(text), SortOrder::Asc);
	assert_eq!(asc("0"), vec![DECIMAL_ASC, 0x02]);
	assert_eq!(asc("1.5"), vec![DECIMAL_ASC, 0x03, 0x80, 0x01, 0x02, 0x06, 0x00]);
	assert_eq!(asc("-1.5"), vec![DECIMAL_ASC, 0x01, 0x7f, 0xfe, 0xfd, 0xf9, 0xff]);
	assert_eq!(asc("0.05"), vec![DECIMAL_ASC, 0x03, 0x7f, 0xff, 0x06, 0x00]);
	assert_eq!(asc("1000"), vec![DECIMAL_ASC, 0x03, 0x80, 0x04, 0x02, 0x00]);
	let desc = encode_directed(&decimal("1.5"), SortOrder::Desc);
	assert_eq!(desc, asc("1.5").iter().map(|byte| !byte).collect::<Vec<_>>());
}

#[test]
fn equal_decimals_with_different_scales_give_identical_keys() {
	// an index keyed on value must not hold 1.5 and 1.50 as two distinct entries
	for group in [
		["1.5", "1.50", "1.500"],
		["0", "0.0", "0.000"],
		["-2", "-2.0", "-2.00"],
		["1000", "1000.0", "1000.000"],
		["-0.01", "-0.010", "-0.0100"],
	] {
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let keys: Vec<Vec<u8>> =
				group.iter().map(|text| encode_directed(&decimal(text), direction)).collect();
			assert!(keys.windows(2).all(|pair| pair[0] == pair[1]), "{group:?} {direction:?}: {keys:02x?}");
		}
	}
}

#[test]
fn decimal_key_order_matches_value_cmp_across_scales_and_signs() {
	// a min/max index reads the first key as the extreme, so decimal key order must equal Value::cmp
	let mut values = decimal_edge_samples();
	for unscaled in [-1001, -1000, -999, -101, -100, -11, -10, -9, -1, 0, 1, 9, 10, 11, 100, 101, 999, 1000, 1001] {
		for scale in 0..4u8 {
			values.push(Value::Decimal(
				Decimal::from_parts(I256::new(unscaled), scale, Precision::MAX).unwrap(),
			));
		}
	}
	values.sort();
	let mismatches = order_mismatches(&values);
	assert!(mismatches.is_empty(), "{} order mismatches:\n{}", mismatches.len(), mismatches.join("\n"));
}

#[test]
fn decimal_keys_reject_malformed_bytes() {
	// every byte sequence the encoder never writes must fail as a keycode error, never decode to a guess
	let column = ValueType::DECIMAL;
	let k = DECIMAL_ASC;
	let mut overflow = vec![k, 0x03, 0x80, 0x4e];
	overflow.extend(repeat_n(0x0a, 78));
	overflow.push(0x00);
	for bytes in [
		vec![],
		vec![k],
		vec![k, 0x00],
		vec![k, 0x04],
		vec![k, 0xff],
		vec![k, 0x03, 0x80],
		vec![k, 0x03, 0x80, 0x01, 0x02, 0x06],
		vec![k, 0x03, 0x80, 0x01, 0x00],
		vec![k, 0x03, 0x80, 0x01, 0x0b, 0x00],
		vec![k, 0x03, 0x80, 0x01, 0xff, 0x00],
		vec![k, 0x01, 0x7f, 0xfe, 0xf4, 0xff],
		vec![k, 0x01, 0x7f, 0xfe, 0xfd, 0xfd],
		vec![k, 0x03, 0x80, 0x01, 0x01, 0x02, 0x00],
		vec![k, 0x03, 0x80, 0x01, 0x02, 0x01, 0x00],
		vec![k, 0x02, 0x02],
		vec![k, 0x03, 0x80, 0x01, 0x02, 0x06, 0x00, 0x00],
		vec![k, 0x03, 0x80, 0x64, 0x02, 0x00],
		vec![k, 0x03, 0x80, 0x4e, 0x02, 0x00],
		vec![k, 0x03, 0x00, 0x00, 0x02, 0x00],
		vec![k, 0x03, 0x7e, 0xd4, 0x02, 0x00],
		overflow,
	] {
		assert_keycode_error(&bytes, &column, SortOrder::Asc);
		assert_keycode_error(&bytes, &ValueType::Any, SortOrder::Asc);
	}
	assert_keycode_error(&[k, 0x03, 0x7f, 0x9c, 0x02, 0x00], &ValueType::Any, SortOrder::Asc);
}

#[test]
fn decimal_keys_reject_every_truncation() {
	// a cut key must never decode to a shorter, different decimal
	for text in ["-123.45", "0.001", "1000", "0"] {
		let bytes = encode_directed(&decimal(text), SortOrder::Asc);
		for len in 0..bytes.len() {
			assert_keycode_error(&bytes[..len], &ValueType::DECIMAL, SortOrder::Asc);
		}
	}
}

#[test]
fn decimal_keys_that_do_not_fit_the_column_type_are_refused() {
	// rounding or truncating to the column type would return a value that was never stored
	for (text, precision, scale) in [("1.25", 10, 1), ("1000", 3, 0), ("123.5", 4, 2), ("-0.001", 5, 2)] {
		let bytes = encode_directed(&decimal(text), SortOrder::Desc);
		let column = ValueType::decimal(Precision::new(precision), Scale::new(scale));
		assert_keycode_error(&bytes, &column, SortOrder::Desc);
	}
}

#[test]
fn extend_decimal_refuses_a_value_wider_than_the_given_precision() {
	// the precision argument guards the write, so a value that cannot fit must fail instead of writing a key
	let mut serializer = KeySerializer::new();
	assert!(serializer
		.extend_decimal(&Decimal::parse("1.25").unwrap(), Precision::new(10), Scale::new(1))
		.is_err());
}

#[test]
fn decimal_keys_under_a_non_decimal_key_type_decode_to_the_minimal_scale() {
	// with no decimal column type the decode must pick the canonical form and refuse scales no decimal can hold
	for (text, parts) in
		[("1.50", (15, 1, 2)), ("1000", (1_000, 0, 4)), ("-0.0100", (-1, 2, 2)), ("0.00", (0, 0, 1))]
	{
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let bytes = encode_directed(&decimal(text), direction);
			let decoded = read_whole(&bytes, &ValueType::Utf8, direction).unwrap();
			assert_eq!(
				decimal_parts(&decoded),
				(I256::new(parts.0), parts.1, parts.2),
				"{text} {direction:?}"
			);
		}
	}
	for bytes in [[DECIMAL_ASC, 0x03, 0x7f, 0x9c, 0x02, 0x00], [DECIMAL_ASC, 0x03, 0x7e, 0xd4, 0x02, 0x00]] {
		assert_keycode_error(&bytes, &ValueType::Utf8, SortOrder::Asc);
	}
}
