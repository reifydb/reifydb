// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
};

pub fn integer_digits(value: &Decimal) -> u8 {
	value.digits().saturating_sub(value.scale())
}

pub fn widened_decimal(
	precision: Precision,
	scale: Scale,
	held_integer_digits: u8,
	value: &Decimal,
) -> (Precision, Scale) {
	let (precision, scale) = (precision.value(), scale.value());
	let needed = held_integer_digits.max(integer_digits(value));
	let wide_scale = scale.max(value.scale()).min(Precision::MAX.value() - needed);
	let wide_precision = ((precision - scale).max(needed) + wide_scale).min(Precision::MAX.value());
	(Precision::new(wide_precision), Scale::new(wide_scale))
}
