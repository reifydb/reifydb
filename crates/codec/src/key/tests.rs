// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use ethnum::I256;
use reifydb_value::value::{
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
};
use uuid::Uuid;

use crate::{
	key::{
		CONTAINER_END, decode_bool, decode_f32, decode_f64, decode_fixed, decode_i8, decode_i16, decode_i32,
		decode_i64, decode_i128, decode_i256, decode_u8, decode_u16, decode_u32, decode_u64, decode_u64_asc,
		decode_u128, decode_u128_asc, decode_u128_varint, encode_bool, encode_bytes, encode_f32, encode_f64,
		encode_fixed, encode_i8, encode_i16, encode_i32, encode_i64, encode_i128, encode_i256, encode_u8,
		encode_u16, encode_u32, encode_u64, encode_u64_asc, encode_u128, encode_u128_asc, encode_u128_varint,
		serializer::KeySerializer,
		sort::SortOrder,
		value::{extend_value_with_direction, read_value_with_direction},
	},
	tag::ValueKind,
};

const DIRECTIONS: [SortOrder; 2] = [SortOrder::Asc, SortOrder::Desc];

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
fn key_primitives_decode_what_their_twins_encode() {
	assert_eq!(decode_bool(encode_bool(true)).unwrap(), true);
	assert_eq!(decode_bool(encode_bool(false)).unwrap(), false);
	for byte in 0x02..=0xffu8 {
		assert!(decode_bool(byte).is_err(), "bool byte 0x{byte:02x} must never decode");
	}
	for f in [
		f32::NEG_INFINITY,
		f32::MIN,
		-1.5,
		-0.0,
		0.0,
		f32::MIN_POSITIVE,
		f32::MAX,
		f32::INFINITY,
		f32::NAN,
		-f32::NAN,
	] {
		assert_eq!(decode_f32(encode_f32(f)).to_bits(), f.to_bits(), "f32 {f} lost bits");
	}
	for f in [
		f64::NEG_INFINITY,
		f64::MIN,
		-1.5,
		-0.0,
		0.0,
		f64::MIN_POSITIVE,
		f64::MAX,
		f64::INFINITY,
		f64::NAN,
		-f64::NAN,
	] {
		assert_eq!(decode_f64(encode_f64(f)).to_bits(), f.to_bits(), "f64 {f} lost bits");
	}
	for i in [i8::MIN, -2, -1, 0, 1, i8::MAX] {
		assert_eq!(decode_i8(encode_i8(i)), i);
	}
	for i in [i16::MIN, -257, -1, 0, 1, 258, i16::MAX] {
		assert_eq!(decode_i16(encode_i16(i)), i);
	}
	for i in [i32::MIN, -65_537, -1, 0, 1, 65_538, i32::MAX] {
		assert_eq!(decode_i32(encode_i32(i)), i);
	}
	for i in [i128::MIN, -(1 << 100) - 3, -1, 0, 1, (1 << 100) + 3, i128::MAX] {
		assert_eq!(decode_i128(encode_i128(i)), i);
	}
	for i in [I256::MIN, I256::new(i128::MIN) - I256::new(5), I256::new(-1), I256::new(0), I256::new(1), I256::MAX]
	{
		assert_eq!(decode_i256(encode_i256(i)), i);
	}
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
fn directed_decimal_reads_only_the_precision_the_encoder_writes() {
	let decimal = Decimal::parse("-123.45").unwrap();
	for (precision, payload) in [(10u8, 16usize), (38, 16), (39, 32), (76, 32)] {
		for direction in DIRECTIONS {
			let mut row = KeySerializer::new();
			row.extend_kind(ValueKind::Decimal);
			row.extend_decimal(&decimal, Precision::new(precision), Scale::new(4)).unwrap();
			if matches!(direction, SortOrder::Asc) {
				row.complement_from(0);
			}
			row.extend_u8(0xabu8);
			let encoded = row.finish().to_vec();
			assert_eq!(encoded.len(), 3 + payload + 1, "precision {precision} wrote an unexpected width");

			let mut input = encoded.as_slice();
			let decoded = read_value_with_direction(&mut input, &ValueType::DECIMAL, direction);
			if precision != Precision::MAX.value() {
				// a precision the encoder never writes must never decode, otherwise one decimal has two
				// keys.
				assert!(decoded.is_err(), "precision {precision} must never decode in {direction:?}");
				assert_eq!(input, encoded.as_slice());
				continue;
			}
			let decoded = decoded.unwrap();
			let Value::Decimal(decoded) = decoded else {
				panic!("precision {precision} decoded to {decoded:?}");
			};
			assert_eq!(decoded.unscaled(), I256::new(-1_234_500));
			assert_eq!(decoded.scale(), 4);
			assert_eq!(decoded.precision(), Precision::new(precision));
			// the reader must never run past the unscaled width into the next key part.
			assert_eq!(input, &[encode_u8(0xab)]);
		}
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
	let mut bad_decimal_digits = vec![ValueKind::Decimal.byte(), encode_u8(3), encode_u8(0)];
	bad_decimal_digits.extend_from_slice(&encode_i128(1000));
	let mut bad_decimal_scale = vec![ValueKind::Decimal.byte(), encode_u8(3), encode_u8(4)];
	bad_decimal_scale.extend_from_slice(&encode_i128(1));
	let mut bad_decimal_precision = vec![ValueKind::Decimal.byte(), encode_u8(77), encode_u8(0)];
	bad_decimal_precision.extend_from_slice(&encode_i256(I256::new(1)));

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
		("decimal with more digits than its precision", bad_decimal_digits),
		("decimal scale above its precision", bad_decimal_scale),
		("decimal precision 77", bad_decimal_precision),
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
fn directed_read_rejects_enum_and_record_kinds() {
	let element = TypeSpec::bare(ValueType::Int32);
	let fields = vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))];
	let record = Value::record(vec![("a".to_string(), Value::Int32(1))], fields.clone());
	let record_spec = TypeSpec::bare(ValueType::record(fields));
	let unsupported = [
		Value::enum_variant(EnumVariant::new("color", "red")),
		record.clone(),
		Value::list(vec![record.clone()], record_spec),
		Value::tuple(vec![Value::Int32(1), record], vec![element, record_spec]),
	];
	for value in unsupported {
		let key_type = value.get_type();
		for direction in DIRECTIONS {
			let encoded = directed(&value, &key_type, direction);
			let mut input = encoded.as_slice();
			// a record at any depth must never decode, otherwise a field name is taken for the end byte.
			assert!(
				read_value_with_direction(&mut input, &key_type, direction).is_err(),
				"{value:?} must never decode in {direction:?}"
			);
			assert_eq!(input, encoded.as_slice());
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
	let inner = Value::list(vec![Value::Int32(-1), Value::Int32(i32::MAX)], int);
	let inner_spec = TypeSpec::bare(inner.get_type());
	let samples = [
		Value::list(vec![], int),
		Value::list(vec![Value::Int32(1), Value::Int32(2)], int),
		Value::list(vec![Value::Utf8("\0".to_string()), Value::Utf8(String::new())], text),
		Value::list(vec![inner.clone(), Value::list(vec![], int)], inner_spec),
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
fn record_field_name_can_begin_with_the_container_end_byte() {
	let record = |name: &str| {
		let fields = vec![(name.to_string(), TypeSpec::bare(ValueType::Int32))];
		let value = Value::record(vec![(name.to_string(), Value::Int32(1))], fields.clone());
		let mut header = KeySerializer::new();
		header.extend_value(&Value::record(vec![], fields));
		let mut row = KeySerializer::new();
		row.extend_value(&value);
		(header.finish().to_vec(), row.finish().to_vec())
	};
	for name in ["", "\0x"] {
		let (empty, full) = record(name);
		let items_at = empty.len() - 1;
		// a reader that stops at the first end byte must take this record for an empty one, so records stay
		// unread.
		assert_eq!(empty[items_at], CONTAINER_END);
		assert_eq!(full[items_at], CONTAINER_END, "field name {name:?} no longer begins with the end byte");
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
