// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::{
	cast::{cast_none, cast_scalar, cast_supported, convert::TargetConvert},
	rows::typed_column,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		blob::Blob,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, interned::Interned, type_spec::TypeSpec},
	},
};
use uuid::Uuid;

fn samples() -> Vec<Value> {
	vec![
		Value::Bool(true),
		Value::int8(1i8),
		Value::int16(1i16),
		Value::int32(1i32),
		Value::int64(1i64),
		Value::Int128(1),
		Value::uint8(1u8),
		Value::uint16(1u16),
		Value::uint32(1u32),
		Value::uint64(1u64),
		Value::Uint128(1),
		Value::float32(1.0f32),
		Value::float64(1.0f64),
		Value::Decimal(Decimal::from_i64(1)),
		Value::utf8("1"),
		Value::Blob(Blob::new(b"1".to_vec())),
		Value::Date(Date::new(2026, 1, 1).unwrap()),
		Value::DateTime(DateTime::new(2026, 1, 1, 0, 0, 0, 0).unwrap()),
		Value::Time(Time::new(1, 0, 0, 0).unwrap()),
		Value::Duration(Duration::new(0, 1, 0).unwrap()),
		Value::Uuid4(Uuid4(Uuid::from_u128(4))),
		Value::Uuid7(Uuid7(Uuid::from_u128(7))),
		Value::IdentityId(IdentityId(Uuid7(Uuid::from_u128(7)))),
		Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "red")),
		Value::list_literal(vec![Value::int32(1i32)]),
		Value::record_literal(vec![("a".to_string(), Value::int32(1i32))]),
		Value::tuple_literal(vec![Value::int32(1i32)]),
	]
}

fn targets() -> Vec<ValueType> {
	let mut targets: Vec<ValueType> = samples().iter().map(Value::get_type).collect();
	targets.push(ValueType::DECIMAL);
	targets.push(ValueType::Any);
	targets.push(ValueType::list(TypeSpec::bare(ValueType::Int32)));
	targets
}

#[test]
fn cast_supported_agrees_with_cast_scalar_for_every_type_pair() {
	// The type-level answer must match the value cast exactly, or a none of type U is refused or let through unlike
	// a value of U.
	let mut mismatches = Vec::new();
	for value in samples() {
		let from = value.get_type();
		for to in targets() {
			let refused = match cast_scalar(
				TargetConvert {
					target: None,
				},
				value.clone(),
				to.clone(),
				&|| Fragment::internal("v"),
			) {
				Ok(_) => false,
				Err(err) => err.0.code == "CAST_001",
			};
			if cast_supported(&from, &to) == refused {
				mismatches.push(format!("{from:?} -> {to:?}: cast_scalar refused={refused}"));
			}
		}
	}
	assert!(mismatches.is_empty(), "cast_supported disagrees with cast_scalar:\n{}", mismatches.join("\n"));
}

#[test]
fn a_blob_is_not_supported_into_a_date() {
	// The write path refuses a none of blob in a date column only if this answer is false.
	assert!(!cast_supported(&ValueType::Blob, &ValueType::Date));
	assert!(cast_supported(&ValueType::Utf8, &ValueType::Date));
}

#[test]
fn a_none_cast_into_any_keeps_its_own_type() {
	// An Any slot has no narrower type to give, so the none's own inner type must survive.
	let cast = cast_none(ValueType::Utf8, &ValueType::Any, &|| Fragment::internal("none")).unwrap();
	assert_eq!(cast, Value::none_of(ValueType::Utf8));
}

#[test]
fn a_declared_any_column_keeps_each_nones_own_type() {
	// Each none in an Any column must keep its own inner type, never collapse to a none of Any.
	let (_, values) = typed_column(
		Some(TypeSpec::optional(ValueType::Any)),
		vec![Value::none_of(ValueType::Int32), Value::none()],
		&|| Fragment::internal("v"),
		|row, expected, found| panic!("row {row} holds {found}, the column is {expected}"),
	)
	.unwrap();
	assert_eq!(values, vec![Value::none_of(ValueType::Int32), Value::none()]);
}
