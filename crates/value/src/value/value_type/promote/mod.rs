// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::min;

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	decimal::arith::arith_digits,
	value_type::ValueType,
};

impl ValueType {
	pub fn promote(left: ValueType, right: ValueType) -> ValueType {
		if matches!(left, ValueType::Any) || matches!(right, ValueType::Any) {
			return ValueType::Any;
		}

		if left == ValueType::Utf8 || right == ValueType::Utf8 {
			return ValueType::Utf8;
		}

		if left == ValueType::Bool || right == ValueType::Bool {
			return ValueType::Bool;
		}

		if matches!(left, ValueType::Decimal { .. }) || matches!(right, ValueType::Decimal { .. }) {
			let (digits, scale) = [left, right]
				.iter()
				.filter_map(arith_digits)
				.fold((0u8, 0u8), |(digits, scale), (d, s)| (digits.max(d), scale.max(s)));
			return ValueType::decimal(
				Precision::new(digits.saturating_add(scale).clamp(1, Precision::MAX.value())),
				Scale::new(scale),
			);
		}

		if left == ValueType::Float64 || right == ValueType::Float64 {
			return ValueType::Float64;
		}

		if left == ValueType::Float32 || right == ValueType::Float32 {
			return ValueType::Float64;
		}

		let signed_order =
			[ValueType::Int8, ValueType::Int16, ValueType::Int32, ValueType::Int64, ValueType::Int128];
		let unsigned_order =
			[ValueType::Uint8, ValueType::Uint16, ValueType::Uint32, ValueType::Uint64, ValueType::Uint128];

		let is_signed = |k: &ValueType| signed_order.contains(k);
		let is_unsigned = |k: &ValueType| unsigned_order.contains(k);

		let rank = |k: &ValueType| match k {
			ValueType::Int8 | ValueType::Uint8 => 0,
			ValueType::Int16 | ValueType::Uint16 => 1,
			ValueType::Int32 | ValueType::Uint32 => 2,
			ValueType::Int64 | ValueType::Uint64 => 3,
			ValueType::Int128 | ValueType::Uint128 => 4,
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
				0 => ValueType::Int8,
				1 => ValueType::Int16,
				2 => ValueType::Int32,
				3 => ValueType::Int64,
				4 => ValueType::Int128,
				_ => ValueType::Int128,
			};
		}

		left
	}
}

#[cfg(test)]
pub mod tests;
