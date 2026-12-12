// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
};
pub mod as_string;
pub mod blob;
pub mod boolean;
pub mod constraint;
pub mod date;
pub mod datetime;
pub mod decimal;
pub mod dictionary;
pub mod diff_type;
pub mod digest;
pub mod duration;
pub mod enum_variant;
pub mod ephemeral_subscription;
pub mod identity;
pub mod into;
pub mod is;
pub mod iso;
pub mod json;
pub mod number;
pub mod ordered_f32;
pub mod ordered_f64;
pub mod partition;
pub mod queue;
pub mod row_number;
pub mod server;
pub mod sumtype;
pub mod system_columns;
pub mod temporal;
pub mod time;
pub mod to_value;
pub mod try_from;
pub mod uuid;
pub mod value_type;

mod any_cell;
mod display;
mod literal;
mod ordering;

use blob::Blob;
use constraint::scale::Scale;
use date::Date;
use datetime::DateTime;
use decimal::Decimal;
use dictionary::DictionaryEntryId;
use digest::Digest;
use duration::Duration;
use enum_variant::EnumVariant;
use ethnum::I256;
use identity::IdentityId;
use ordered_f32::OrderedF32;
use ordered_f64::OrderedF64;
use time::Time;
use uuid::{Uuid4, Uuid7};
use value_type::{
	ValueType,
	interned::{TypeEntry, TypeRef},
	type_spec::TypeSpec,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Value {
	None {
		inner: ValueType,
	},

	Bool(bool),

	Float32(OrderedF32),

	Float64(OrderedF64),

	Int8(i8),

	Int16(i16),

	Int32(i32),

	Int64(i64),

	Int128(i128),

	Utf8(String),

	Uint8(u8),

	Uint16(u16),

	Uint32(u32),

	Uint64(u64),

	Uint128(u128),

	Date(Date),

	DateTime(DateTime),

	Time(Time),

	Duration(Duration),

	IdentityId(IdentityId),

	Uuid4(Uuid4),

	Uuid7(Uuid7),

	Blob(Blob),

	Decimal(Decimal),

	Any(Box<Value>),

	DictionaryId(DictionaryEntryId, #[serde(with = "value_type::interned::spec_wire")] TypeRef),

	Type(ValueType),

	List(Vec<Value>, #[serde(with = "value_type::interned::spec_wire")] TypeRef),

	Record(Vec<(String, Value)>, #[serde(with = "value_type::interned::fields_wire")] TypeRef),

	Tuple(Vec<Value>, #[serde(with = "value_type::interned::elements_wire")] TypeRef),

	Digest(Box<Digest>),

	Enum(EnumVariant, #[serde(with = "value_type::interned::name_wire")] TypeRef),
}

impl Value {
	pub fn none() -> Self {
		Value::None {
			inner: ValueType::Any,
		}
	}

	pub fn zero_of(value_type: &ValueType) -> Option<Self> {
		Some(match value_type {
			ValueType::Int8 => Value::Int8(0),
			ValueType::Int16 => Value::Int16(0),
			ValueType::Int32 => Value::Int32(0),
			ValueType::Int64 => Value::Int64(0),
			ValueType::Int128 => Value::Int128(0),
			ValueType::Uint8 => Value::Uint8(0),
			ValueType::Uint16 => Value::Uint16(0),
			ValueType::Uint32 => Value::Uint32(0),
			ValueType::Uint64 => Value::Uint64(0),
			ValueType::Uint128 => Value::Uint128(0),
			ValueType::Float32 => Value::Float32(OrderedF32::zero()),
			ValueType::Float64 => Value::Float64(OrderedF64::zero()),
			ValueType::Decimal {
				precision,
				scale,
			} => Value::Decimal(Decimal::from_parts(I256::ZERO, scale.value(), *precision)?),
			_ => return None,
		})
	}

	pub fn none_of(ty: ValueType) -> Self {
		Value::None {
			inner: ty,
		}
	}

	pub fn adopt(self, slot: &ValueType) -> Result<Value, ValueError> {
		Ok(match (self, slot) {
			(
				Value::None {
					inner: ValueType::Any,
				},
				_,
			) => Value::none_of(*slot),
			(value @ (Value::List(..) | Value::Record(..) | Value::Tuple(..)), _)
				if !value.adoptable(slot) =>
			{
				value
			}
			(Value::List(items, _), ValueType::List(slot_element)) => {
				let element = slot_element.spec().value_type;
				Value::List(
					items.into_iter().map(|item| item.adopt(&element)).collect::<Result<_, _>>()?,
					*slot_element,
				)
			}
			(Value::Record(fields, _), ValueType::Record(slot_fields)) => Value::Record(
				fields.into_iter()
					.zip(slot_fields.fields())
					.map(|((name, value), (_, spec))| Ok((name, value.adopt(&spec.value_type)?)))
					.collect::<Result<_, ValueError>>()?,
				*slot_fields,
			),
			(Value::Tuple(items, _), ValueType::Tuple(slot_elements)) => Value::Tuple(
				items.into_iter()
					.zip(slot_elements.elements())
					.map(|(item, spec)| item.adopt(&spec.value_type))
					.collect::<Result<_, _>>()?,
				*slot_elements,
			),
			(
				Value::Decimal(decimal),
				ValueType::Decimal {
					precision,
					scale,
				},
			) => Value::Decimal(decimal.fits(precision.value(), scale.value()).ok_or_else(|| {
				ValueError::from(TypeError::NumberOutOfRange {
					target: *slot,
					fragment: Fragment::None,
					descriptor: None,
				})
			})?),
			(value, _) => value,
		})
	}

	fn adoptable(&self, slot: &ValueType) -> bool {
		match (self, slot) {
			(
				Value::None {
					inner: ValueType::Any,
				},
				_,
			) => true,
			(Value::List(items, _), ValueType::List(element)) => {
				let element = element.spec().value_type;
				items.iter().all(|item| item.adoptable(&element))
			}
			(Value::Record(fields, _), ValueType::Record(specs)) => {
				let specs = specs.fields();
				fields.len() == specs.len()
					&& fields.iter().zip(specs).all(|((name, value), (declared_name, spec))| {
						name == declared_name && value.adoptable(&spec.value_type)
					})
			}
			(Value::Tuple(items, _), ValueType::Tuple(specs)) => {
				let specs = specs.elements();
				items.len() == specs.len()
					&& items.iter().zip(specs).all(|(item, spec)| item.adoptable(&spec.value_type))
			}
			(value, slot) => value.fits(slot),
		}
	}

	pub fn is_none(&self) -> bool {
		matches!(self, Value::None { .. })
	}

	pub fn bool(v: impl Into<bool>) -> Self {
		Value::Bool(v.into())
	}

	pub fn float32(v: impl Into<f32>) -> Self {
		OrderedF32::try_from(v.into()).map(Value::Float32).unwrap_or(Value::None {
			inner: ValueType::Float32,
		})
	}

	pub fn float64(v: impl Into<f64>) -> Self {
		OrderedF64::try_from(v.into()).map(Value::Float64).unwrap_or(Value::None {
			inner: ValueType::Float64,
		})
	}

	pub fn int8(v: impl Into<i8>) -> Self {
		Value::Int8(v.into())
	}

	pub fn int16(v: impl Into<i16>) -> Self {
		Value::Int16(v.into())
	}

	pub fn int32(v: impl Into<i32>) -> Self {
		Value::Int32(v.into())
	}

	pub fn int64(v: impl Into<i64>) -> Self {
		Value::Int64(v.into())
	}

	pub fn int128(v: impl Into<i128>) -> Self {
		Value::Int128(v.into())
	}

	pub fn utf8(v: impl Into<String>) -> Self {
		Value::Utf8(v.into())
	}

	pub fn uint8(v: impl Into<u8>) -> Self {
		Value::Uint8(v.into())
	}

	pub fn uint16(v: impl Into<u16>) -> Self {
		Value::Uint16(v.into())
	}

	pub fn uint32(v: impl Into<u32>) -> Self {
		Value::Uint32(v.into())
	}

	pub fn uint64(v: impl Into<u64>) -> Self {
		Value::Uint64(v.into())
	}

	pub fn uint128(v: impl Into<u128>) -> Self {
		Value::Uint128(v.into())
	}

	pub fn date(v: impl Into<Date>) -> Self {
		Value::Date(v.into())
	}

	pub fn datetime(v: impl Into<DateTime>) -> Self {
		Value::DateTime(v.into())
	}

	pub fn time(v: impl Into<Time>) -> Self {
		Value::Time(v.into())
	}

	pub fn duration(v: impl Into<Duration>) -> Self {
		Value::Duration(v.into())
	}

	pub fn duration_nanoseconds(nanoseconds: i64) -> Self {
		Value::Duration(Duration::from_nanoseconds_const(nanoseconds))
	}

	pub fn duration_milliseconds(milliseconds: i64) -> Self {
		Value::Duration(Duration::from_milliseconds_const(milliseconds))
	}

	pub fn duration_seconds(seconds: i64) -> Self {
		Value::Duration(Duration::from_seconds_const(seconds))
	}

	pub fn duration_minutes(minutes: i64) -> Self {
		Value::Duration(Duration::from_minutes_const(minutes))
	}

	pub fn duration_hours(hours: i64) -> Self {
		Value::Duration(Duration::from_hours_const(hours))
	}

	pub fn identityid(v: impl Into<IdentityId>) -> Self {
		Value::IdentityId(v.into())
	}

	pub fn uuid4(v: impl Into<Uuid4>) -> Self {
		Value::Uuid4(v.into())
	}

	pub fn uuid7(v: impl Into<Uuid7>) -> Self {
		Value::Uuid7(v.into())
	}

	pub fn blob(v: impl Into<Blob>) -> Self {
		Value::Blob(v.into())
	}

	pub fn any(v: impl Into<Value>) -> Self {
		Value::Any(Box::new(v.into()))
	}

	pub fn list(items: Vec<Value>, element: TypeSpec) -> Self {
		Value::List(items, TypeRef::of(TypeEntry::Spec(element)))
	}

	pub fn record(fields: Vec<(String, Value)>, types: Vec<(String, TypeSpec)>) -> Self {
		Value::Record(fields, TypeRef::of(TypeEntry::Fields(types)))
	}

	pub fn tuple(items: Vec<Value>, types: Vec<TypeSpec>) -> Self {
		Value::Tuple(items, TypeRef::of(TypeEntry::Elements(types)))
	}

	pub fn enum_variant(variant: EnumVariant) -> Self {
		let r#enum = TypeRef::of(TypeEntry::Name(variant.r#enum.clone()));
		Value::Enum(variant, r#enum)
	}

	pub fn dictionary_id(entry: impl Into<DictionaryEntryId>, decoded: TypeSpec) -> Self {
		Value::DictionaryId(entry.into(), TypeRef::of(TypeEntry::Spec(decoded)))
	}

	pub fn to_usize(&self) -> Option<usize> {
		match self {
			Value::Uint8(v) => Some(*v as usize),
			Value::Uint16(v) => Some(*v as usize),
			Value::Uint32(v) => Some(*v as usize),
			Value::Uint64(v) => usize::try_from(*v).ok(),
			Value::Uint128(v) => usize::try_from(*v).ok(),
			Value::Int8(v) => usize::try_from(*v).ok(),
			Value::Int16(v) => usize::try_from(*v).ok(),
			Value::Int32(v) => usize::try_from(*v).ok(),
			Value::Int64(v) => usize::try_from(*v).ok(),
			Value::Int128(v) => usize::try_from(*v).ok(),
			Value::Float32(v) => {
				let f = v.value();
				if f >= 0.0 {
					Some(f as usize)
				} else {
					None
				}
			}
			Value::Float64(v) => {
				let f = v.value();
				if f >= 0.0 {
					Some(f as usize)
				} else {
					None
				}
			}
			Value::Decimal(v) => i128::try_from(v.trunc()).ok().and_then(|n| usize::try_from(n).ok()),
			Value::Utf8(s) => {
				let s = s.trim();
				if let Ok(n) = s.parse::<u64>() {
					usize::try_from(n).ok()
				} else if let Ok(f) = s.parse::<f64>() {
					if f >= 0.0 {
						Some(f as usize)
					} else {
						None
					}
				} else {
					None
				}
			}
			_ => None,
		}
	}
}

impl Value {
	pub fn fits(&self, declared: &ValueType) -> bool {
		match (self, declared) {
			(
				Value::Decimal(_),
				ValueType::Decimal {
					..
				},
			) => true,
			(Value::List(items, _), ValueType::List(spec)) => {
				let spec = spec.spec();
				items.iter().all(|item| item.fits_spec(&spec))
			}
			(Value::Record(fields, _), ValueType::Record(specs)) => {
				let specs = specs.fields();
				fields.len() == specs.len()
					&& fields.iter().zip(specs).all(|((name, value), (declared_name, spec))| {
						name == declared_name && value.fits_spec(spec)
					})
			}
			(Value::Tuple(items, _), ValueType::Tuple(specs)) => {
				let specs = specs.elements();
				items.len() == specs.len()
					&& items.iter().zip(specs).all(|(item, spec)| item.fits_spec(spec))
			}
			_ => self.get_type() == *declared,
		}
	}

	fn fits_spec(&self, spec: &TypeSpec) -> bool {
		match self {
			Value::None {
				..
			} => spec.optional,
			value => value.fits(&spec.value_type),
		}
	}

	pub fn get_type(&self) -> ValueType {
		match self {
			Value::None {
				inner,
			} => *inner,
			Value::Bool(_) => ValueType::Bool,
			Value::Float32(_) => ValueType::Float32,
			Value::Float64(_) => ValueType::Float64,
			Value::Int8(_) => ValueType::Int8,
			Value::Int16(_) => ValueType::Int16,
			Value::Int32(_) => ValueType::Int32,
			Value::Int64(_) => ValueType::Int64,
			Value::Int128(_) => ValueType::Int128,
			Value::Utf8(_) => ValueType::Utf8,
			Value::Uint8(_) => ValueType::Uint8,
			Value::Uint16(_) => ValueType::Uint16,
			Value::Uint32(_) => ValueType::Uint32,
			Value::Uint64(_) => ValueType::Uint64,
			Value::Uint128(_) => ValueType::Uint128,
			Value::Date(_) => ValueType::Date,
			Value::DateTime(_) => ValueType::DateTime,
			Value::Time(_) => ValueType::Time,
			Value::Duration(_) => ValueType::Duration,
			Value::IdentityId(_) => ValueType::IdentityId,
			Value::Uuid4(_) => ValueType::Uuid4,
			Value::Uuid7(_) => ValueType::Uuid7,
			Value::Blob(_) => ValueType::Blob,
			Value::Decimal(v) => ValueType::decimal(v.precision(), Scale::new(v.scale())),
			Value::Any(_) => ValueType::Any,
			Value::DictionaryId(_, decoded) => ValueType::DictionaryId(*decoded),
			Value::Type(t) => *t,
			Value::List(_, element) => ValueType::List(*element),
			Value::Record(_, fields) => ValueType::Record(*fields),
			Value::Tuple(_, elements) => ValueType::Tuple(*elements),
			Value::Digest(digest) => digest.value_type(),
			Value::Enum(_, r#enum) => ValueType::Enum(*r#enum),
		}
	}

	pub fn unwrap_any(&self) -> &Value {
		match self {
			Value::Any(inner) => inner.unwrap_any(),
			other => other,
		}
	}
}

#[cfg(test)]
mod tests;
