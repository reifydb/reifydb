// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_value::{
	error::{BinaryOp, ValueError},
	value::{
		Value,
		blob::Blob,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

use crate::tree::{
	eval::arith::Whole,
	typed::{Eval, Typed, compared},
};

pub(crate) trait Native: Sized + Clone + Ord + Send + Sync + 'static {
	fn wrap(eval: Eval<Self>) -> Typed;

	fn unwrap(typed: Typed) -> Option<Eval<Self>>;

	fn read(row: &Row, slot: RowSlot) -> Result<Option<Self>, ValueError>;

	fn of(value: &Value) -> Option<Self>;

	fn into_value(self) -> Value;
}

macro_rules! impl_native {
	($($variant:ident => $native:ty, |$row:ident, $slot:ident| $read:expr;)*) => {
		$(
			impl Native for $native {
				fn wrap(eval: Eval<Self>) -> Typed {
					Typed::$variant(eval)
				}

				fn unwrap(typed: Typed) -> Option<Eval<Self>> {
					match typed {
						Typed::$variant(eval) => Some(eval),
						_ => None,
					}
				}

				fn read($row: &Row, $slot: RowSlot) -> Result<Option<Self>, ValueError> {
					$read
				}

				fn of(value: &Value) -> Option<Self> {
					match value {
						Value::$variant(value) => Some(value.clone()),
						_ => None,
					}
				}

				fn into_value(self) -> Value {
					Value::$variant(self)
				}
			}
		)*

		pub(crate) fn answer(typed: &Typed, row: &Row) -> Result<Option<Value>, ValueError> {
			Ok(match typed {
				$(Typed::$variant(eval) => eval(row)?.map(Value::$variant),)*
				Typed::Utf8(text) => text.get(row).map(|text| Value::Utf8(text.to_string())),
				Typed::Blob(bytes) => bytes.get(row).map(|bytes| Value::Blob(Blob::from_slice(bytes))),
			})
		}

		pub(crate) fn typed_direct(op: BinaryOp, left: Typed, right: Typed) -> Option<Typed> {
			match (left, right) {
				$(
					(Typed::$variant(left), Typed::$variant(right)) => {
						Some(Typed::Bool(Box::new(move |row: &Row| {
							let left = left(row)?;
							let right = right(row)?;
							match (left, right) {
								(Some(left), Some(right)) => Ok(Some(compared(&op, &left, &right)?)),
								_ => Ok(None),
							}
						})))
					}
				)*
				_ => None,
			}
		}
	};
}

impl_native! {
	Bool => bool, |row, slot| Ok(row.bool(slot));
	Int8 => i8, |row, slot| Ok(row.i8(slot));
	Int16 => i16, |row, slot| Ok(row.i16(slot));
	Int32 => i32, |row, slot| Ok(row.i32(slot));
	Int64 => i64, |row, slot| Ok(row.i64(slot));
	Int128 => i128, |row, slot| Ok(row.i128(slot));
	Uint8 => u8, |row, slot| Ok(row.u8(slot));
	Uint16 => u16, |row, slot| Ok(row.u16(slot));
	Uint32 => u32, |row, slot| Ok(row.u32(slot));
	Uint64 => u64, |row, slot| Ok(row.u64(slot));
	Uint128 => u128, |row, slot| Ok(row.u128(slot));
	Float32 => OrderedF32, |row, slot| row.f32(slot).map(OrderedF32::try_from).transpose();
	Float64 => OrderedF64, |row, slot| row.f64(slot).map(OrderedF64::try_from).transpose();
	Decimal => Decimal, |row, slot| Ok(row.decimal(slot));
	Date => Date, |row, slot| Ok(row.date(slot));
	DateTime => DateTime, |row, slot| Ok(row.datetime(slot));
	Time => Time, |row, slot| Ok(row.time(slot));
	Duration => Duration, |row, slot| Ok(row.duration(slot));
	IdentityId => IdentityId, |row, slot| Ok(row.identity_id(slot));
	Uuid4 => Uuid4, |row, slot| Ok(row.uuid4(slot));
	Uuid7 => Uuid7, |row, slot| Ok(row.uuid7(slot));
}

macro_rules! with_native {
	($value_type:expr, $alias:ident => $body:expr) => {
		match $value_type {
			ValueType::Bool => with_native!(@one bool, $alias, $body),
			ValueType::Int8 => with_native!(@one i8, $alias, $body),
			ValueType::Int16 => with_native!(@one i16, $alias, $body),
			ValueType::Int32 => with_native!(@one i32, $alias, $body),
			ValueType::Int64 => with_native!(@one i64, $alias, $body),
			ValueType::Int128 => with_native!(@one i128, $alias, $body),
			ValueType::Uint8 => with_native!(@one u8, $alias, $body),
			ValueType::Uint16 => with_native!(@one u16, $alias, $body),
			ValueType::Uint32 => with_native!(@one u32, $alias, $body),
			ValueType::Uint64 => with_native!(@one u64, $alias, $body),
			ValueType::Uint128 => with_native!(@one u128, $alias, $body),
			ValueType::Float32 => with_native!(@one OrderedF32, $alias, $body),
			ValueType::Float64 => with_native!(@one OrderedF64, $alias, $body),
			ValueType::Decimal {
				..
			} => with_native!(@one Decimal, $alias, $body),
			ValueType::Date => with_native!(@one Date, $alias, $body),
			ValueType::DateTime => with_native!(@one DateTime, $alias, $body),
			ValueType::Time => with_native!(@one Time, $alias, $body),
			ValueType::Duration => with_native!(@one Duration, $alias, $body),
			ValueType::IdentityId => with_native!(@one IdentityId, $alias, $body),
			ValueType::Uuid4 => with_native!(@one Uuid4, $alias, $body),
			ValueType::Uuid7 => with_native!(@one Uuid7, $alias, $body),
			_ => None,
		}
	};
	(@one $native:ty, $alias:ident, $body:expr) => {{
		type $alias = $native;
		Some($body)
	}};
}

pub(crate) fn typed_column(value_type: &ValueType, slot: RowSlot) -> Option<Typed> {
	with_native!(value_type, T => T::wrap(Box::new(move |row: &Row| T::read(row, slot))))
}

pub(crate) fn typed_constant(value_type: &ValueType, value: &Value) -> Option<Typed> {
	with_native!(value_type, T => {
		let constant = match value {
			Value::None {
				..
			} => None,
			value => Some(T::of(value)?),
		};
		T::wrap(Box::new(move |_: &Row| Ok(constant.clone())))
	})
}

macro_rules! wholes {
	($typed:expr, signed [$($signed:ident),*], unsigned [$($unsigned:ident),*]) => {
		match $typed {
			$(Typed::$signed(eval) => {
				Some(Box::new(move |row: &Row| Ok(eval(row)?.map(|value| Whole::Signed(i128::from(value))))) as Eval<Whole>)
			})*
			$(Typed::$unsigned(eval) => {
				Some(Box::new(move |row: &Row| Ok(eval(row)?.map(|value| Whole::Unsigned(u128::from(value))))) as Eval<Whole>)
			})*
			_ => None,
		}
	};
}

pub(crate) fn whole_of(typed: Typed) -> Option<Eval<Whole>> {
	wholes!(typed, signed [Int8, Int16, Int32, Int64, Int128], unsigned [Uint8, Uint16, Uint32, Uint64, Uint128])
}
