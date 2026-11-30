// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::min;

use ValueType::*;

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

impl ValueType {
	pub fn promote(left: ValueType, right: ValueType) -> ValueType {
		if matches!(left, Any) || matches!(right, Any) {
			return Any;
		}

		if matches!(left, Option(_)) || matches!(right, Option(_)) {
			return left;
		}

		if left == Utf8 || right == Utf8 {
			return Utf8;
		}

		if left == Boolean || right == Boolean {
			return Boolean;
		}

		if matches!(left, Decimal { .. }) || matches!(right, Decimal { .. }) {
			let scale = left.scale().max(right.scale()).unwrap_or(Scale::MIN);
			return ValueType::decimal(Precision::MAX, scale);
		}

		if left == Float8 || right == Float8 {
			return Float8;
		}

		if left == Float4 || right == Float4 {
			return Float8;
		}

		let signed_order = [Int1, Int2, Int4, Int8, Int16];
		let unsigned_order = [Uint1, Uint2, Uint4, Uint8, Uint16];

		let is_signed = |k: &ValueType| signed_order.contains(k);
		let is_unsigned = |k: &ValueType| unsigned_order.contains(k);

		let rank = |k: &ValueType| match k {
			Int1 | Uint1 => 0,
			Int2 | Uint2 => 1,
			Int4 | Uint4 => 2,
			Int8 | Uint8 => 3,
			Int16 | Uint16 => 4,
			_ => usize::MAX,
		};

		if is_signed(&left) && is_signed(&right) {
			return signed_order[min(rank(&left).max(rank(&right)), 3) + 1].clone();
		}

		if is_unsigned(&left) && is_unsigned(&right) {
			return unsigned_order[min(rank(&left).max(rank(&right)), 3) + 1].clone();
		}

		if (is_signed(&left) && is_unsigned(&right)) || (is_unsigned(&left) && is_signed(&right)) {
			return match rank(&left).max(rank(&right)) + 1 {
				0 => Int1,
				1 => Int2,
				2 => Int4,
				3 => Int8,
				4 => Int16,
				_ => Int16,
			};
		}

		left
	}
}

#[cfg(test)]
pub mod tests;
