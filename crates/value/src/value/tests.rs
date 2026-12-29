// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	collections::{BTreeMap, hash_map::DefaultHasher},
	hash::{Hash, Hasher},
	ptr,
	str::FromStr,
};

use ::uuid::Uuid as StdUuid;
use ethnum::I256;
use postcard::{from_bytes, to_allocvec};

use super::*;
use crate::value::{
	blob::Blob,
	constraint::precision::Precision,
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	duration::Duration,
	identity::IdentityId,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
};

#[test]
fn a_plain_none_adopts_the_slot_type() {
	// A plain none entering a typed slot must become a none of that type, or the slot holds a none it does not
	// declare.
	assert_eq!(Value::none().adopt(&ValueType::Int32).unwrap(), Value::none_of(ValueType::Int32));
}

#[test]
fn a_typed_none_keeps_its_own_inner_type() {
	// Adoption must never retype a typed none, otherwise a mismatched none silently passes as the slot type.
	assert_eq!(Value::none_of(ValueType::Utf8).adopt(&ValueType::Int32).unwrap(), Value::none_of(ValueType::Utf8));
}

#[test]
fn a_defined_value_is_left_alone_by_adopt() {
	// Adoption only touches the plain none, so a defined value of another type must reach the type check unchanged.
	assert_eq!(Value::Utf8("a".to_string()).adopt(&ValueType::Int32).unwrap(), Value::Utf8("a".to_string()));
}

#[test]
fn adopting_into_an_any_slot_keeps_the_plain_none() {
	// An Any slot has no narrower type to give, so the plain none must stay plain.
	assert_eq!(Value::none().adopt(&ValueType::Any).unwrap(), Value::none());
}

#[test]
fn nones_of_different_types_never_compare_equal() {
	// Ord must agree with ==, otherwise a sorted map collapses two unequal nones into one key.
	let int = Value::none_of(ValueType::Int32);
	let utf8 = Value::none_of(ValueType::Utf8);
	assert_ne!(int, utf8);
	assert_ne!(int.cmp(&utf8), Ordering::Equal);
	assert_eq!(int.cmp(&Value::none_of(ValueType::Int32)), Ordering::Equal);
}

#[test]
fn a_sorted_map_keeps_nones_of_different_types_apart() {
	// A map keyed by values must hold one entry per distinct none, or a typed none silently overwrites another.
	let mut map = BTreeMap::new();
	map.insert(Value::none_of(ValueType::Int32), 1);
	map.insert(Value::none_of(ValueType::Utf8), 2);
	map.insert(Value::none(), 3);
	assert_eq!(map.len(), 3);
	assert_eq!(map[&Value::none_of(ValueType::Utf8)], 2);
}

#[test]
fn nones_still_sort_after_every_defined_value() {
	// Comparing inner types must not move a none ahead of a defined value.
	assert_eq!(Value::none_of(ValueType::Int32).cmp(&Value::Int32(i32::MAX)), Ordering::Greater);
	assert_eq!(Value::Utf8("z".to_string()).cmp(&Value::none()), Ordering::Less);
}

#[test]
fn equal_nones_hash_equally_and_typed_nones_hash_apart() {
	// The hash must follow == exactly, so equal nones collide and typed nones of other types spread out.
	let hash = |value: &Value| {
		let mut hasher = DefaultHasher::new();
		value.hash(&mut hasher);
		hasher.finish()
	};
	assert_eq!(hash(&Value::none_of(ValueType::Int32)), hash(&Value::none_of(ValueType::Int32)));
	assert_ne!(hash(&Value::none_of(ValueType::Int32)), hash(&Value::none_of(ValueType::Utf8)));
}

#[test]
fn to_usize_uint8() {
	assert_eq!(Value::uint8(42u8).to_usize(), Some(42));
}

#[test]
fn to_usize_uint16() {
	assert_eq!(Value::uint16(1000u16).to_usize(), Some(1000));
}

#[test]
fn to_usize_uint32() {
	assert_eq!(Value::uint32(100_000u32).to_usize(), Some(100_000));
}

#[test]
fn to_usize_uint64() {
	assert_eq!(Value::uint64(1_000_000u64).to_usize(), Some(1_000_000));
}

#[test]
fn to_usize_uint128() {
	assert_eq!(Value::Uint128(500u128).to_usize(), Some(500));
}

#[test]
fn to_usize_int8() {
	assert_eq!(Value::int8(100i8).to_usize(), Some(100));
}

#[test]
fn to_usize_int16() {
	assert_eq!(Value::int16(5000i16).to_usize(), Some(5000));
}

#[test]
fn to_usize_int32() {
	assert_eq!(Value::int32(50_000i32).to_usize(), Some(50_000));
}

#[test]
fn to_usize_int64() {
	assert_eq!(Value::int64(1_000_000i64).to_usize(), Some(1_000_000));
}

#[test]
fn to_usize_int128() {
	assert_eq!(Value::Int128(999i128).to_usize(), Some(999));
}

#[test]
fn to_usize_float32() {
	assert_eq!(Value::float32(42.0f32).to_usize(), Some(42));
}

#[test]
fn to_usize_float64() {
	assert_eq!(Value::float64(42.0f64).to_usize(), Some(42));
}

#[test]
fn to_usize_decimal() {
	assert_eq!(Value::Decimal(Decimal::from_i64(42)).to_usize(), Some(42));
}

#[test]
fn to_usize_int8_negative() {
	assert_eq!(Value::int8(-1i8).to_usize(), None);
}

#[test]
fn to_usize_int16_negative() {
	assert_eq!(Value::int16(-100i16).to_usize(), None);
}

#[test]
fn to_usize_int32_negative() {
	assert_eq!(Value::int32(-1i32).to_usize(), None);
}

#[test]
fn to_usize_int64_negative() {
	assert_eq!(Value::int64(-1i64).to_usize(), None);
}

#[test]
fn to_usize_int128_negative() {
	assert_eq!(Value::Int128(-1i128).to_usize(), None);
}

#[test]
fn to_usize_float32_negative() {
	assert_eq!(Value::float32(-1.0f32).to_usize(), None);
}

#[test]
fn to_usize_float64_negative() {
	assert_eq!(Value::float64(-1.0f64).to_usize(), None);
}

#[test]
fn to_usize_zero() {
	assert_eq!(Value::uint8(0u8).to_usize(), Some(0));
}

#[test]
fn to_usize_int8_zero() {
	assert_eq!(Value::int8(0i8).to_usize(), Some(0));
}

#[test]
fn to_usize_float32_zero() {
	assert_eq!(Value::float32(0.0f32).to_usize(), Some(0));
}

#[test]
fn to_usize_boolean_none() {
	assert_eq!(Value::bool(true).to_usize(), None);
}

#[test]
fn to_usize_utf8_integer() {
	assert_eq!(Value::utf8("42").to_usize(), Some(42));
}

#[test]
fn to_usize_utf8_float() {
	assert_eq!(Value::utf8("3.7").to_usize(), Some(3));
}

#[test]
fn to_usize_utf8_negative() {
	assert_eq!(Value::utf8("-5").to_usize(), None);
}

#[test]
fn to_usize_utf8_negative_float() {
	assert_eq!(Value::utf8("-1.5").to_usize(), None);
}

#[test]
fn to_usize_utf8_whitespace() {
	assert_eq!(Value::utf8("  42  ").to_usize(), Some(42));
}

#[test]
fn to_usize_utf8_zero() {
	assert_eq!(Value::utf8("0").to_usize(), Some(0));
}

#[test]
fn to_usize_utf8_non_numeric() {
	assert_eq!(Value::utf8("hello").to_usize(), None);
}

#[test]
fn to_usize_utf8_empty() {
	assert_eq!(Value::utf8("").to_usize(), None);
}

#[test]
fn to_usize_none_none() {
	assert_eq!(Value::none().to_usize(), None);
}

#[test]
fn to_usize_float64_fractional() {
	assert_eq!(Value::float64(3.7f64).to_usize(), Some(3));
}

#[test]
fn to_usize_decimal_fractional() {
	assert_eq!(Value::Decimal(Decimal::from_str("3.7").unwrap()).to_usize(), Some(3));
}

#[test]
fn test_none_with_same_inner_type_are_equal() {
	assert_eq!(Value::none_of(ValueType::Duration), Value::none_of(ValueType::Duration));
}

#[test]
fn test_none_with_different_inner_type_are_not_equal() {
	assert_ne!(Value::none_of(ValueType::Duration), Value::none_of(ValueType::Bool));
}

#[test]
fn test_none_any_is_not_equal_to_none_of_concrete_type() {
	assert_ne!(Value::none(), Value::none_of(ValueType::Duration));
}

#[test]
fn test_value_every_arm_round_trips() {
	let values = vec![
		Value::None {
			inner: ValueType::Utf8,
		},
		Value::Bool(true),
		Value::Float32(OrderedF32::try_from(1.5f32).unwrap()),
		Value::Float64(OrderedF64::try_from(-2.25f64).unwrap()),
		Value::Int8(-8),
		Value::Int16(-1_600),
		Value::Int32(-320_000),
		Value::Int64(-64_000_000_000),
		Value::Int128(i128::MIN),
		Value::Utf8("state".to_string()),
		Value::Uint8(8),
		Value::Uint16(1_600),
		Value::Uint32(320_000),
		Value::Uint64(64_000_000_000),
		Value::Uint128(u128::MAX),
		Value::Date(Date::new(2026, 7, 20).unwrap()),
		Value::DateTime(DateTime::new(2026, 7, 20, 12, 34, 56, 789).unwrap()),
		Value::Time(Time::new(23, 59, 59, 1).unwrap()),
		Value::Duration(Duration::new(1, 2, 3).unwrap()),
		Value::IdentityId(IdentityId(Uuid7(StdUuid::from_bytes([
			0x01, 0x8F, 0x2A, 0x3B, 0x4C, 0x5D, 0x70, 0x07, 0x80, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,
		])))),
		Value::Uuid4(Uuid4(StdUuid::from_u128(4))),
		Value::Uuid7(Uuid7(StdUuid::from_u128(77))),
		Value::Blob(Blob::new(vec![1, 2, 3])),
		Value::Decimal(Decimal::from_parts(I256::from(-12345i128), 3, Precision::new(5)).unwrap()),
		Value::Any(Box::new(Value::Bool(false))),
		Value::dictionary_id(DictionaryEntryId::U128(u128::MAX), ScalarType::Utf8),
		Value::Type(ValueType::record(vec![("k".to_string(), TypeSpec::bare(ValueType::Int32))])),
		Value::list(vec![Value::Int32(1), Value::Int32(2)], TypeSpec::bare(ValueType::Int32)),
		Value::record(
			vec![("k".to_string(), Value::Int64(9))],
			vec![("k".to_string(), TypeSpec::bare(ValueType::Int64))],
		),
		Value::tuple(
			vec![
				Value::Bool(true),
				Value::None {
					inner: ValueType::Any,
				},
			],
			vec![TypeSpec::bare(ValueType::Bool), TypeSpec::optional(ValueType::Any)],
		),
	];

	let bytes = to_allocvec(&values).unwrap();
	let restored: Vec<Value> = from_bytes(&bytes).unwrap();
	assert_eq!(restored, values);
}

#[test]
fn dictionary_ids_order_by_number_then_width_consistent_with_equality() {
	let id = |entry| Value::dictionary_id(entry, ScalarType::Utf8);
	assert_eq!(id(DictionaryEntryId::U64(1)).cmp(&id(DictionaryEntryId::U8(5))), Ordering::Less);
	assert_eq!(id(DictionaryEntryId::U16(300)).cmp(&id(DictionaryEntryId::U32(1))), Ordering::Greater);
	assert_ne!(id(DictionaryEntryId::U8(1)), id(DictionaryEntryId::U32(1)));
	assert_eq!(id(DictionaryEntryId::U8(1)).cmp(&id(DictionaryEntryId::U32(1))), Ordering::Less);
	assert_eq!(id(DictionaryEntryId::U32(1)).cmp(&id(DictionaryEntryId::U32(1))), Ordering::Equal);
}

#[test]
fn an_empty_list_literal_takes_its_slot_element_type() {
	// An empty list keeping element any would disagree with the list column it lands in.
	let slot = ValueType::list_of(ValueType::Int64);
	assert_eq!(Value::list_literal(vec![]).get_type(), ValueType::list_of(ValueType::Any));
	assert_eq!(Value::list_literal(vec![]).adopt(&slot).unwrap().get_type(), slot);
	let held = Value::list_literal(vec![Value::Int8(1)]).adopt(&slot).unwrap();
	assert_eq!(held.get_type(), ValueType::list_of(ValueType::Int8));
}

#[test]
fn a_decimal_adopts_the_slot_precision_and_scale() {
	// A decimal read back from key bytes at max precision must regain its column type, or it disagrees with the
	// column.
	let slot = ValueType::decimal(Precision::new(10), Scale::new(2));
	let read_back = Value::Decimal(Decimal::from_parts(I256::new(15), 1, Precision::MAX).unwrap());
	let adopted = read_back.adopt(&slot).unwrap();
	assert_eq!(adopted.get_type(), slot);
	assert_eq!(adopted, Value::Decimal(Decimal::parse("1.50").unwrap()));
}

#[test]
fn a_decimal_wider_than_the_slot_is_refused_by_adopt() {
	// Adoption must never truncate digits or scale to force a decimal into a narrower slot.
	let slot = ValueType::decimal(Precision::new(4), Scale::new(2));
	assert!(Value::Decimal(Decimal::parse("123.4").unwrap()).adopt(&slot).is_err());
	assert!(Value::Decimal(Decimal::parse("1.234").unwrap()).adopt(&slot).is_err());
}

#[test]
fn a_list_record_and_tuple_whose_items_fit_take_the_slot_type() {
	// A container keeping its literal type in a typed column gets another key type prefix and sorts apart from its
	// peers.
	let pair = ValueType::tuple(vec![TypeSpec::bare(ValueType::Int32), TypeSpec::bare(ValueType::Utf8)]);
	let list_slot = ValueType::list(TypeSpec::bare(pair.clone()));
	let list = Value::list_literal(vec![Value::none_of(pair.clone())]);
	assert_ne!(list.get_type(), list_slot);
	assert_eq!(list.adopt(&list_slot).unwrap().get_type(), list_slot);

	let record_slot = ValueType::record(vec![("a".to_string(), TypeSpec::optional(ValueType::Int32))]);
	let record = Value::record_literal(vec![("a".to_string(), Value::Int32(1))]);
	assert_eq!(record.adopt(&record_slot).unwrap().get_type(), record_slot);

	let tuple = Value::tuple_literal(vec![Value::none(), Value::utf8("a")]);
	let adopted = tuple.adopt(&pair).unwrap();
	assert_eq!(adopted.get_type(), pair);
	let Value::Tuple(elements, _) = &adopted else {
		panic!("adopt must keep a tuple a tuple");
	};
	assert_eq!(elements[0].get_type(), ValueType::Int32);
}

#[test]
fn a_nested_decimal_takes_the_slot_precision() {
	// A decimal inside a container must regain its declared precision too, or equal values encode to different
	// keys.
	let decimal = ValueType::decimal(Precision::new(10), Scale::new(2));
	let slot = ValueType::list(TypeSpec::bare(ValueType::tuple(vec![TypeSpec::bare(decimal.clone())])));
	let read_back = Value::Decimal(Decimal::from_parts(I256::new(15), 1, Precision::MAX).unwrap());
	let adopted = Value::list_literal(vec![Value::tuple_literal(vec![read_back])]).adopt(&slot).unwrap();
	assert_eq!(adopted.get_type(), slot);
	let Value::List(items, _) = adopted else {
		panic!("adopt must keep a list a list");
	};
	let Value::Tuple(elements, _) = &items[0] else {
		panic!("adopt must keep a tuple a tuple");
	};
	assert_eq!(elements[0].get_type(), decimal);
}

#[test]
fn a_container_item_that_cannot_take_the_slot_type_is_an_error() {
	// A nested decimal wider than its slot must fail the write, never be stored truncated or under its own type.
	let slot = ValueType::list(TypeSpec::bare(ValueType::decimal(Precision::new(4), Scale::new(2))));
	let wide = Value::list_literal(vec![Value::Decimal(Decimal::parse("123.4").unwrap())]);
	assert!(wide.adopt(&slot).is_err());
	let record_slot = ValueType::record(vec![(
		"a".to_string(),
		TypeSpec::bare(ValueType::decimal(Precision::new(4), Scale::new(2))),
	)]);
	let record = Value::record_literal(vec![("a".to_string(), Value::Decimal(Decimal::parse("1.234").unwrap()))]);
	assert!(record.adopt(&record_slot).is_err());
}

fn enum_name(name: &str) -> Interned<String> {
	// The lookup is spelled out here, so a test that wants one handle twice must clone it.
	Interned::of(name.to_string())
}

fn enum_hash(value: &Value) -> u64 {
	// The hash of the value as a map key sees it, never of one of its parts.
	let mut hasher = DefaultHasher::new();
	value.hash(&mut hasher);
	hasher.finish()
}

#[test]
fn an_enum_value_reports_the_very_name_it_was_built_with() {
	// A value that copies or looks its name up again pays a lock or an allocation for every row of an enum column.
	let name = enum_name("color_same_handle");
	let value = Value::Enum(EnumVariant::new(name.clone(), "red"));
	let ValueType::Enum(reported) = value.get_type() else {
		panic!("an enum value must report an enum type, not {:?}", value.get_type());
	};
	assert!(
		ptr::eq::<String>(&*reported, &*name),
		"the type must be the handle the value holds, never a second one"
	);
	let Value::Enum(variant) = &value else {
		panic!("the value must stay an enum");
	};
	assert!(ptr::eq::<String>(&*variant.r#enum, &*name), "the value must hold the handle it was given");
	assert_eq!(variant.variant, "red");
}

#[test]
fn an_enum_variant_holds_one_handle_and_one_text() {
	// A second name inside the value would bring the per-row allocation back, so its size must never exceed one of
	// each.
	assert_eq!(size_of::<EnumVariant>(), size_of::<Interned<String>>() + size_of::<String>());
}

#[test]
fn enum_values_compare_order_and_hash_by_name_then_variant() {
	// Names made in reverse order must still sort by their text, otherwise a sort depends on which query ran first.
	let later = enum_name("enum_order_zzz_made_first");
	let earlier = enum_name("enum_order_aaa_made_second");
	let value = |name: &Interned<String>, variant: &str| Value::Enum(EnumVariant::new(name.clone(), variant));

	assert_eq!(value(&earlier, "b").cmp(&value(&later, "a")), Ordering::Less, "the name must decide first");
	assert_eq!(value(&later, "a").cmp(&value(&later, "b")), Ordering::Less, "then the variant");
	assert_ne!(value(&later, "a"), value(&earlier, "a"), "the same variant of another enum must differ");

	let looked_up_again = Value::Enum(EnumVariant::new(enum_name("enum_order_zzz_made_first"), "a"));
	assert_eq!(value(&later, "a"), looked_up_again);
	assert_eq!(value(&later, "a").cmp(&looked_up_again), Ordering::Equal);
	assert_eq!(enum_hash(&value(&later, "a")), enum_hash(&looked_up_again));
}

#[test]
fn an_enum_variant_is_written_as_its_two_texts_and_read_back() {
	// A changed serde form would make every stored or sent enum value unreadable, so it must stay name then
	// variant.
	let variant = EnumVariant::new(enum_name("color_wire"), "red");
	let bytes = to_allocvec(&variant).unwrap();
	assert_eq!(bytes, to_allocvec(&("color_wire".to_string(), "red".to_string())).unwrap());
	let back: EnumVariant = from_bytes(&bytes).unwrap();
	assert_eq!(back, variant);
	assert!(ptr::eq::<String>(&*back.r#enum, &*variant.r#enum), "a name read back must be the one already alive");
}
