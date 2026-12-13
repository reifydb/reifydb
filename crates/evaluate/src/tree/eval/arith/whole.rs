// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Ordering;

use reifydb_value::value::{Value, value_type::ValueType};

use crate::tree::cell::Shape;

pub(crate) enum Whole {
	Signed(i128),
	Unsigned(u128),
}

impl Whole {
	pub(crate) fn of(value: &Value, shape: &Shape) -> Option<Self> {
		let Shape::Typed(declared) = shape else {
			return None;
		};
		Some(match (value, declared) {
			(Value::Int8(value), ValueType::Int8) => Whole::Signed(i128::from(*value)),
			(Value::Int16(value), ValueType::Int16) => Whole::Signed(i128::from(*value)),
			(Value::Int32(value), ValueType::Int32) => Whole::Signed(i128::from(*value)),
			(Value::Int64(value), ValueType::Int64) => Whole::Signed(i128::from(*value)),
			(Value::Int128(value), ValueType::Int128) => Whole::Signed(*value),
			(Value::Uint8(value), ValueType::Uint8) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint16(value), ValueType::Uint16) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint32(value), ValueType::Uint32) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint64(value), ValueType::Uint64) => Whole::Unsigned(u128::from(*value)),
			(Value::Uint128(value), ValueType::Uint128) => Whole::Unsigned(*value),
			_ => return None,
		})
	}

	pub(crate) fn order(&self, other: &Whole) -> Ordering {
		match (self, other) {
			(Whole::Signed(left), Whole::Signed(right)) => left.cmp(right),
			(Whole::Unsigned(left), Whole::Unsigned(right)) => left.cmp(right),
			(Whole::Signed(left), Whole::Unsigned(right)) => match u128::try_from(*left) {
				Ok(left) => left.cmp(right),
				Err(_) => Ordering::Less,
			},
			(Whole::Unsigned(left), Whole::Signed(right)) => match u128::try_from(*right) {
				Ok(right) => left.cmp(&right),
				Err(_) => Ordering::Greater,
			},
		}
	}
}
