// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	fmt,
	fmt::{Display, Formatter},
	hash,
	str::FromStr,
};

use ethnum::I256;

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		constraint::{precision::Precision, scale::Scale},
		value_type::ValueType,
	},
};

pub mod arith;
pub mod parse;
pub mod unscaled;
pub mod widen;

mod from_primitive;
mod serialize;

use arith::{ArithOp, decimal_arith_target};
use unscaled::{ParseError, Parsed};

#[derive(Clone, Debug)]
pub struct Decimal {
	unscaled: I256,
	scale: u8,
	precision: u8,
}

impl Default for Decimal {
	fn default() -> Self {
		Self::zero()
	}
}

impl Decimal {
	pub fn from_parts(unscaled: I256, scale: u8, precision: Precision) -> Option<Self> {
		let precision = precision.value();
		(scale <= precision && unscaled::in_range(unscaled) && unscaled::digits(unscaled) <= precision)
			.then_some(Self {
				unscaled,
				scale,
				precision,
			})
	}

	pub fn parse(text: &str) -> Result<Self, ParseError> {
		let (unscaled, scale) = Parsed::parse(text)?.to_decimal()?;
		Ok(Self::fitted(unscaled, scale))
	}

	pub fn zero() -> Self {
		Self::integer(I256::ZERO)
	}

	pub fn one() -> Self {
		Self::from_i64(1)
	}

	pub fn from_i64(value: i64) -> Self {
		Self::integer(I256::new(value as i128))
	}

	pub fn from_i128(value: i128) -> Self {
		Self::integer(I256::new(value))
	}

	pub fn from_u128(value: u128) -> Self {
		Self::integer(I256::from_words(0, value as i128))
	}

	pub fn from_f64(value: f64) -> Option<Self> {
		if !value.is_finite() {
			return None;
		}
		Self::from_float_text(&format!("{value:e}"))
	}

	pub fn from_f32(value: f32) -> Option<Self> {
		if !value.is_finite() {
			return None;
		}
		Self::from_float_text(&format!("{value:e}"))
	}

	pub fn saturated(negative: bool, scale: u8) -> Self {
		Self {
			unscaled: if negative {
				unscaled::MIN
			} else {
				unscaled::MAX
			},
			scale: scale.min(Scale::MAX.value()),
			precision: Precision::MAX.value(),
		}
	}

	pub fn unscaled(&self) -> I256 {
		self.unscaled
	}

	pub fn scale(&self) -> u8 {
		self.scale
	}

	pub fn precision(&self) -> Precision {
		Precision::new(self.precision)
	}

	pub fn digits(&self) -> u8 {
		unscaled::digits(self.unscaled)
	}

	pub fn is_zero(&self) -> bool {
		self.unscaled == I256::ZERO
	}

	pub fn is_negative(&self) -> bool {
		self.unscaled.is_negative()
	}

	pub fn negate(&self) -> Self {
		Self {
			unscaled: self.unscaled.wrapping_neg(),
			scale: self.scale,
			precision: self.precision,
		}
	}

	pub fn abs(&self) -> Self {
		Self {
			unscaled: self.unscaled.wrapping_abs(),
			scale: self.scale,
			precision: self.precision,
		}
	}

	pub fn trunc(&self) -> I256 {
		match unscaled::pow10(self.scale) {
			Some(divisor) => self.unscaled.wrapping_div(divisor),
			None => I256::ZERO,
		}
	}

	pub fn ceil(&self) -> I256 {
		match unscaled::pow10(self.scale) {
			Some(divisor) if self.unscaled.wrapping_rem(divisor) > I256::ZERO => {
				self.trunc().wrapping_add(I256::ONE)
			}
			_ => self.trunc(),
		}
	}

	pub fn floor(&self) -> I256 {
		match unscaled::pow10(self.scale) {
			Some(divisor) if self.unscaled.wrapping_rem(divisor) < I256::ZERO => {
				self.trunc().wrapping_sub(I256::ONE)
			}
			_ => self.trunc(),
		}
	}

	pub fn to_f64(&self) -> f64 {
		self.exponent_text().parse().expect("a decimal exponent text always parses as f64")
	}

	pub fn to_f32(&self) -> f32 {
		self.exponent_text().parse().expect("a decimal exponent text always parses as f32")
	}

	pub fn rescale(&self, scale: u8) -> Option<Self> {
		if scale >= self.scale {
			let unscaled = unscaled::upscale(self.unscaled, scale - self.scale)?;
			return self.rescaled(unscaled, scale);
		}
		let divisor = unscaled::pow10(self.scale - scale)?;
		if self.unscaled.wrapping_rem(divisor) != I256::ZERO {
			return None;
		}
		self.rescaled(self.unscaled.wrapping_div(divisor), scale)
	}

	pub fn round_to_scale(&self, scale: u8) -> Option<Self> {
		if scale >= self.scale {
			return self.rescale(scale);
		}
		self.rescaled(unscaled::round_half_up(self.unscaled, self.scale - scale), scale)
	}

	pub fn fits(&self, precision: u8, scale: u8) -> Option<Self> {
		let rescaled = self.rescale(scale)?;
		Self::from_parts(rescaled.unscaled, scale, Precision::try_new(precision).ok()?)
	}

	pub fn checked_add(&self, other: &Self) -> Option<Self> {
		let scale = self.scale.max(other.scale);
		let left = unscaled::upscale(self.unscaled, scale - self.scale)?;
		let right = unscaled::upscale(other.unscaled, scale - other.scale)?;
		self.arith_result(ArithOp::Add, other, left.checked_add(right)?, scale)
	}

	pub fn checked_sub(&self, other: &Self) -> Option<Self> {
		let scale = self.scale.max(other.scale);
		let left = unscaled::upscale(self.unscaled, scale - self.scale)?;
		let right = unscaled::upscale(other.unscaled, scale - other.scale)?;
		self.arith_result(ArithOp::Sub, other, left.checked_sub(right)?, scale)
	}

	pub fn checked_mul(&self, other: &Self) -> Option<Self> {
		let scale = self.scale.checked_add(other.scale)?;
		if let Some(product) = self
			.unscaled
			.checked_mul(other.unscaled)
			.and_then(|unscaled| self.arith_result(ArithOp::Mul, other, unscaled, scale))
		{
			return Some(product);
		}
		let ((left, left_scale), (right, right_scale)) = (self.normalized(), other.normalized());
		self.arith_result(ArithOp::Mul, other, left.checked_mul(right)?, left_scale + right_scale)
	}

	pub fn checked_pow(&self, exp: u32) -> Option<Self> {
		let (unscaled, scale) = self.normalized();
		let scale = u8::try_from(u32::from(scale).checked_mul(exp)?).ok()?;
		let unscaled = unscaled.checked_pow(exp)?;
		if exp == 0 {
			return Self::from_parts(unscaled, scale, Precision::MIN);
		}
		let factor = self.digits_and_scale();
		let mut target = factor;
		for _ in 1..exp.min(u32::from(Precision::MAX.value()) + 1) {
			let (precision, scale) = decimal_arith_target(ArithOp::Mul, target, factor);
			target = (precision.value() - scale.value(), scale.value());
		}
		Self::from_parts(unscaled, scale, Self::floor_precision(target.0 + target.1, unscaled, scale))
	}

	pub fn checked_div(&self, other: &Self) -> Option<Self> {
		if other.is_zero() {
			return None;
		}
		let scale = self.scale.max(other.scale).max(6);
		let extra = u32::from(scale - self.scale) + u32::from(other.scale);
		let magnitude =
			unscaled::divide_half_up(self.unscaled.wrapping_abs(), other.unscaled.wrapping_abs(), extra)?;
		let unscaled = if self.is_negative() != other.is_negative() {
			magnitude.wrapping_neg()
		} else {
			magnitude
		};
		self.arith_result(ArithOp::Div, other, unscaled, scale)
	}

	pub fn checked_rem(&self, other: &Self) -> Option<Self> {
		if other.is_zero() {
			return None;
		}
		let scale = self.scale.max(other.scale);
		let dividend = self.unscaled.wrapping_abs();
		let magnitude = match unscaled::upscale(other.unscaled.wrapping_abs(), scale - other.scale) {
			Some(divisor) => {
				unscaled::shifted_remainder(dividend.wrapping_rem(divisor), divisor, scale - self.scale)
			}
			None => unscaled::upscale(dividend, scale - self.scale)?,
		};
		let unscaled = if self.is_negative() {
			magnitude.wrapping_neg()
		} else {
			magnitude
		};
		self.arith_result(ArithOp::Rem, other, unscaled, scale)
	}

	pub fn saturating_add(&self, other: &Self) -> Self {
		self.checked_add(other)
			.unwrap_or_else(|| Self::saturated(*self < other.negate(), self.scale.max(other.scale)))
	}

	pub fn saturating_sub(&self, other: &Self) -> Self {
		self.checked_sub(other).unwrap_or_else(|| Self::saturated(*self < *other, self.scale.max(other.scale)))
	}

	pub fn saturating_mul(&self, other: &Self) -> Self {
		if let Some(product) = self.checked_mul(other) {
			return product;
		}
		let scale = u16::from(self.scale) + u16::from(other.scale);
		if scale > u16::from(Scale::MAX.value())
			&& let Some(product) = self.unscaled.checked_mul(other.unscaled)
		{
			let drop = u8::try_from(scale - u16::from(Scale::MAX.value())).unwrap_or(u8::MAX);
			return Self {
				unscaled: unscaled::round_half_up(product, drop),
				scale: Scale::MAX.value(),
				precision: Precision::MAX.value(),
			};
		}
		Self::saturated(
			self.is_negative() != other.is_negative(),
			scale.min(u16::from(Scale::MAX.value())) as u8,
		)
	}

	pub fn saturating_div(&self, other: &Self) -> Self {
		let scale = self.scale.max(other.scale).max(6);
		if other.is_zero() {
			return self
				.arith_result(ArithOp::Div, other, I256::ZERO, scale)
				.expect("a zero quotient fits the division target");
		}
		self.checked_div(other)
			.unwrap_or_else(|| Self::saturated(self.is_negative() != other.is_negative(), scale))
	}

	pub fn saturating_rem(&self, other: &Self) -> Self {
		if other.is_zero() {
			return self
				.arith_result(ArithOp::Rem, other, I256::ZERO, 0)
				.expect("a zero remainder fits the remainder target");
		}
		self.checked_rem(other)
			.unwrap_or_else(|| Self::saturated(self.is_negative(), self.scale.max(other.scale)))
	}

	fn integer(unscaled: I256) -> Self {
		Self::fitted(unscaled, 0)
	}

	fn fitted(unscaled: I256, scale: u8) -> Self {
		Self {
			unscaled,
			scale,
			precision: unscaled::digits(unscaled).max(scale).max(1),
		}
	}

	fn from_float_text(text: &str) -> Option<Self> {
		let (unscaled, scale) = Parsed::parse(text).ok()?.to_rounded_decimal().ok()?;
		(scale <= Scale::MAX.value() && unscaled::in_range(unscaled)).then(|| Self::fitted(unscaled, scale))
	}

	fn digits_and_scale(&self) -> (u8, u8) {
		(self.precision - self.scale, self.scale)
	}

	fn floor_precision(precision: u8, unscaled: I256, scale: u8) -> Precision {
		Precision::new(precision.max(unscaled::digits(unscaled)).max(scale).clamp(1, Precision::MAX.value()))
	}

	fn rescaled(&self, unscaled: I256, scale: u8) -> Option<Self> {
		let precision = (self.precision - self.scale).saturating_add(scale);
		if !unscaled::in_range(unscaled) {
			return None;
		}
		Self::from_parts(unscaled, scale, Self::floor_precision(precision, unscaled, scale))
	}

	fn arith_result(&self, op: ArithOp, other: &Self, unscaled: I256, scale: u8) -> Option<Self> {
		if scale > Scale::MAX.value() || !unscaled::in_range(unscaled) {
			return None;
		}
		let (precision, _) = decimal_arith_target(op, self.digits_and_scale(), other.digits_and_scale());
		Self::from_parts(unscaled, scale, Self::floor_precision(precision.value(), unscaled, scale))
	}

	fn exponent_text(&self) -> String {
		format!("{}e-{}", self.unscaled, self.scale)
	}

	fn normalized(&self) -> (I256, u8) {
		let ten = I256::new(10);
		let mut unscaled = self.unscaled;
		let mut scale = self.scale;
		while scale > 0 && unscaled.wrapping_rem(ten) == I256::ZERO {
			unscaled = unscaled.wrapping_div(ten);
			scale -= 1;
		}
		(unscaled, scale)
	}

	pub fn normalize(&self) -> Self {
		let (unscaled, scale) = self.normalized();
		Self {
			unscaled,
			scale,
			precision: self.precision,
		}
	}
}

impl PartialEq for Decimal {
	fn eq(&self, other: &Self) -> bool {
		self.normalized() == other.normalized()
	}
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Decimal {
	fn cmp(&self, other: &Self) -> Ordering {
		let scale = self.scale.max(other.scale);
		let left = unscaled::upscale(self.unscaled, scale - self.scale);
		let right = unscaled::upscale(other.unscaled, scale - other.scale);
		match (left, right) {
			(Some(left), Some(right)) => left.cmp(&right),
			(None, _) if self.is_negative() => Ordering::Less,
			(None, _) => Ordering::Greater,
			(_, None) if other.is_negative() => Ordering::Greater,
			(_, None) => Ordering::Less,
		}
	}
}

impl hash::Hash for Decimal {
	fn hash<H: hash::Hasher>(&self, state: &mut H) {
		self.normalized().hash(state);
	}
}

impl Display for Decimal {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		let magnitude = self.unscaled.wrapping_abs().to_string();
		let sign = if self.is_negative() {
			"-"
		} else {
			""
		};
		let scale = self.scale as usize;
		if scale == 0 {
			return write!(f, "{sign}{magnitude}");
		}
		let padded = if magnitude.len() <= scale {
			format!("{}{}", "0".repeat(scale + 1 - magnitude.len()), magnitude)
		} else {
			magnitude
		};
		let (integer, fraction) = padded.split_at(padded.len() - scale);
		write!(f, "{sign}{integer}.{fraction}")
	}
}

impl FromStr for Decimal {
	type Err = ValueError;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		Self::parse(s).map_err(|error| parse_error(error, Fragment::None))
	}
}

pub(crate) fn parse_error(error: ParseError, fragment: Fragment) -> ValueError {
	match error {
		ParseError::Invalid => TypeError::InvalidNumberFormat {
			target: ValueType::DECIMAL,
			fragment,
		}
		.into(),
		ParseError::OutOfRange => TypeError::NumberOutOfRange {
			target: ValueType::DECIMAL,
			fragment,
			descriptor: None,
		}
		.into(),
	}
}

#[cfg(test)]
pub mod tests;
