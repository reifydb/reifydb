// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ArithOp {
	Add,
	Sub,
	Mul,
	Div,
	Rem,
}

pub fn decimal_arith_target(op: ArithOp, left: (u8, u8), right: (u8, u8)) -> (Precision, Scale) {
	let ((left_digits, left_scale), (right_digits, right_scale)) = (left, right);
	let (digits, scale) = match op {
		ArithOp::Add | ArithOp::Sub => (left_digits.max(right_digits) + 1, left_scale.max(right_scale)),
		ArithOp::Mul => {
			let (digits, scale) = (left_digits + right_digits, left_scale + right_scale);
			if digits.saturating_add(scale) > Precision::MAX.value() {
				(digits, scale.min(6).max(Precision::MAX.value().saturating_sub(digits)))
			} else {
				(digits, scale)
			}
		}
		ArithOp::Div => (left_digits + right_scale, left_scale.max(right_scale).max(6)),
		ArithOp::Rem => (left_digits.min(right_digits), left_scale.max(right_scale)),
	};
	let scale = scale.min(Scale::MAX.value());
	let precision = Precision::new(digits.saturating_add(scale).clamp(1, Precision::MAX.value()));
	(precision, Scale::new(scale))
}

fn integer_digits(ty: &ValueType) -> Option<u8> {
	match ty {
		ValueType::Int8 | ValueType::Uint8 => Some(3),
		ValueType::Int16 | ValueType::Uint16 => Some(5),
		ValueType::Int32 | ValueType::Uint32 => Some(10),
		ValueType::Int64 => Some(19),
		ValueType::Uint64 => Some(20),
		ValueType::Int128 | ValueType::Uint128 => Some(39),
		_ => None,
	}
}

pub fn family_digits(ty: &ValueType) -> Option<(u8, u8)> {
	match ty {
		ValueType::Decimal {
			precision,
			scale,
		} => Some((precision.value() - scale.value(), scale.value())),
		_ => integer_digits(ty).map(|digits| (digits, 0)),
	}
}

pub fn is_family(ty: &ValueType) -> bool {
	matches!(ty, ValueType::Decimal { .. })
}

pub(crate) fn arith_digits(ty: &ValueType) -> Option<(u8, u8)> {
	if ty.is_floating_point() {
		return family_digits(&ValueType::DECIMAL);
	}
	family_digits(ty)
}

pub fn arith_target(op: ArithOp, left: ValueType, right: ValueType) -> ValueType {
	if !(is_family(&left) || is_family(&right)) {
		return ValueType::promote(left, right);
	}
	let (Some(left_digits), Some(right_digits)) = (arith_digits(&left), arith_digits(&right)) else {
		return ValueType::promote(left, right);
	};
	let (precision, scale) = decimal_arith_target(op, left_digits, right_digits);
	ValueType::decimal(precision, scale)
}
