// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::{
	config::ExtensionParams,
	value::{
		Value,
		blob::Blob,
		constraint::{Constraint, TypeConstraint, bytes::FieldBytes, precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::{DictionaryEntryId, DictionaryId},
		digest::Digest,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		row_number::RowNumber,
		sumtype::SumTypeId,
		time::Time,
		uuid::Uuid4,
		value_type::{ValueType, interned::Interned, scalar::ScalarType, type_spec::TypeSpec},
	},
};

use crate::flow::{operator::view::in_process::DictionaryValues, port::sample::PortSample};

pub(crate) const DIGEST_ACCURACY: u32 = 10_000;

impl PortSample for DateTime {
	fn samples() -> Vec<Self> {
		vec![DateTime::from_nanos(0), DateTime::from_nanos(-1), DateTime::from_nanos(0x0102_0304_0506_0708)]
	}
}

impl PortSample for RowNumber {
	fn samples() -> Vec<Self> {
		vec![RowNumber(1), RowNumber(u64::MAX)]
	}
}

impl PortSample for DictionaryId {
	fn samples() -> Vec<Self> {
		vec![DictionaryId(1), DictionaryId(u64::MAX)]
	}
}

impl PortSample for DictionaryEntryId {
	fn samples() -> Vec<Self> {
		vec![
			DictionaryEntryId::U8(1),
			DictionaryEntryId::U16(0x0102),
			DictionaryEntryId::U32(0x0102_0304),
			DictionaryEntryId::U64(0x0102_0304_0506_0708),
			DictionaryEntryId::U128(u128::MAX - 1),
		]
	}
}

impl PortSample for Value {
	fn samples() -> Vec<Self> {
		let mut samples = stored_values();
		let text = Value::Utf8("item".to_string());
		samples.extend([
			Value::none(),
			Value::none_of(ValueType::Utf8),
			Value::Type(ValueType::list_of(ValueType::Int8)),
			Value::list(
				vec![Value::Int32(1), Value::none_of(ValueType::Int32)],
				TypeSpec {
					value_type: ValueType::Int32,
					optional: true,
				},
			),
			Value::tuple_literal(vec![Value::Bool(true), text.clone()]),
			Value::record_literal(vec![("field".to_string(), text)]),
			Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "red")),
		]);
		samples
	}
}

pub(crate) fn stored_values() -> Vec<Value> {
	vec![
		Value::Bool(true),
		Value::Float32(OrderedF32::try_from(1.5).expect("1.5 is a number")),
		Value::Float64(OrderedF64::try_from(-2.25).expect("-2.25 is a number")),
		Value::Int8(-1),
		Value::Int16(-2),
		Value::Int32(-3),
		Value::Int64(-4),
		Value::Int128(-5),
		Value::Utf8("text".to_string()),
		Value::Uint8(1),
		Value::Uint16(2),
		Value::Uint32(3),
		Value::Uint64(4),
		Value::Uint128(5),
		Value::Date(Date::from_days_since_epoch(7).expect("day 7 is a date")),
		Value::DateTime(DateTime::from_nanos(9)),
		Value::Time(Time::from_nanos_since_midnight(11).expect("11 nanos is a time")),
		Value::Duration(Duration::new(1, 2, 3).expect("the parts are in range")),
		Value::IdentityId(IdentityId::root()),
		Value::Uuid4(Uuid4::default()),
		Value::Uuid7(IdentityId::system().value()),
		Value::Blob(Blob::from_slice(&[0, 0xff])),
		Value::Decimal(Decimal::from_i64(-12)),
		Value::any(Value::Int8(3)),
		Value::dictionary_id(DictionaryEntryId::U32(6), ScalarType::Utf8),
		Value::Digest(Box::new(digest())),
	]
}

pub(crate) fn digest() -> Digest {
	let mut digest = Digest::new(ScalarType::Float64, DIGEST_ACCURACY).expect("the digest type is valid");
	digest.add_value(&Value::Float64(OrderedF64::zero())).expect("a float fits a float digest");
	digest
}

pub(crate) fn decimal_type() -> ValueType {
	ValueType::Decimal {
		precision: Precision::new(12),
		scale: Scale::new(3),
	}
}

impl PortSample for TypeConstraint {
	fn samples() -> Vec<Self> {
		vec![
			TypeConstraint::of(ValueType::Int32),
			TypeConstraint::optional_of(decimal_type()),
			TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(16))),
			TypeConstraint::dictionary(DictionaryId(4), ValueType::Uint16, ScalarType::Utf8),
			TypeConstraint::sumtype(SumTypeId(5)),
		]
	}
}

impl PortSample for DictionaryValues {
	fn samples() -> Vec<Self> {
		let entries = |count: u32| -> HashMap<DictionaryEntryId, Value> {
			(0..count).map(|id| (DictionaryEntryId::U32(id), Value::Utf8(format!("entry {id}")))).collect()
		};
		let mixed = [(DictionaryEntryId::U16(1), Value::Int8(1)), (DictionaryEntryId::U8(200), Value::Int8(2))];
		vec![
			DictionaryValues::new(),
			DictionaryValues::from([(3, entries(0))]),
			DictionaryValues::from([(9, entries(12)), (0, entries(1)), (4, HashMap::from(mixed))]),
		]
	}
}

impl PortSample for ExtensionParams {
	fn samples() -> Vec<Self> {
		let many = (0u8..12).map(|key| (format!("key{key}"), Value::Uint8(key))).collect();
		vec![ExtensionParams::new("", HashMap::new()), ExtensionParams::new("operator", many)]
	}
}
