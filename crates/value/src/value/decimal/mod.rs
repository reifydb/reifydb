// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	fmt,
	fmt::{Display, Formatter},
	hash,
	str::FromStr,
};

use arrow_buffer::i256;
use serde::{
	Deserialize, Deserializer, Serialize, Serializer,
	de::{self, Visitor},
};

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::value_type::ValueType,
};

pub mod parse;
pub mod unscaled;

use unscaled::{MAX_DIGITS, ParseError, Parsed};

#[derive(Clone, Debug, Default)]
pub struct Decimal {
	unscaled: i256,
	scale: u8,
}

impl Decimal {
	pub const MAX_SCALE: u8 = MAX_DIGITS;

	pub fn from_parts(unscaled: i256, scale: u8) -> Option<Self> {
		(scale <= MAX_DIGITS && unscaled::in_range(unscaled)).then_some(Self {
			unscaled,
			scale,
		})
	}

	pub fn parse(text: &str) -> Result<Self, ParseError> {
		let (unscaled, scale) = Parsed::parse(text)?.to_decimal()?;
		Ok(Self {
			unscaled,
			scale,
		})
	}

	pub fn zero() -> Self {
		Self::default()
	}

	pub fn one() -> Self {
		Self::from_i64(1)
	}

	pub fn from_i64(value: i64) -> Self {
		Self::integer(i256::from_i128(value as i128))
	}

	pub fn from_i128(value: i128) -> Self {
		Self::integer(i256::from_i128(value))
	}

	pub fn from_u128(value: u128) -> Self {
		Self::integer(i256::from_parts(value, 0))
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
			scale: scale.min(MAX_DIGITS),
		}
	}

	pub fn unscaled(&self) -> i256 {
		self.unscaled
	}

	pub fn scale(&self) -> u8 {
		self.scale
	}

	pub fn digits(&self) -> u8 {
		unscaled::digits(self.unscaled)
	}

	pub fn is_zero(&self) -> bool {
		self.unscaled == i256::ZERO
	}

	pub fn is_negative(&self) -> bool {
		self.unscaled.is_negative()
	}

	pub fn negate(&self) -> Self {
		Self {
			unscaled: self.unscaled.wrapping_neg(),
			scale: self.scale,
		}
	}

	pub fn abs(&self) -> Self {
		Self {
			unscaled: self.unscaled.wrapping_abs(),
			scale: self.scale,
		}
	}

	pub fn trunc(&self) -> i256 {
		match unscaled::pow10(self.scale) {
			Some(divisor) => self.unscaled.wrapping_div(divisor),
			None => i256::ZERO,
		}
	}

	pub fn ceil(&self) -> i256 {
		match unscaled::pow10(self.scale) {
			Some(divisor) if self.unscaled.wrapping_rem(divisor) > i256::ZERO => {
				self.trunc().wrapping_add(i256::ONE)
			}
			_ => self.trunc(),
		}
	}

	pub fn floor(&self) -> i256 {
		match unscaled::pow10(self.scale) {
			Some(divisor) if self.unscaled.wrapping_rem(divisor) < i256::ZERO => {
				self.trunc().wrapping_sub(i256::ONE)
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
			return Self::from_parts(unscaled, scale);
		}
		let divisor = unscaled::pow10(self.scale - scale)?;
		if self.unscaled.wrapping_rem(divisor) != i256::ZERO {
			return None;
		}
		Self::from_parts(self.unscaled.wrapping_div(divisor), scale)
	}

	pub fn round_to_scale(&self, scale: u8) -> Option<Self> {
		if scale >= self.scale {
			return self.rescale(scale);
		}
		Self::from_parts(unscaled::round_half_up(self.unscaled, self.scale - scale), scale)
	}

	pub fn fits(&self, precision: u8, scale: u8) -> Option<Self> {
		let rescaled = self.rescale(scale)?;
		(rescaled.digits() <= precision).then_some(rescaled)
	}

	pub fn checked_add(&self, other: &Self) -> Option<Self> {
		let scale = self.scale.max(other.scale);
		let left = unscaled::upscale(self.unscaled, scale - self.scale)?;
		let right = unscaled::upscale(other.unscaled, scale - other.scale)?;
		Self::from_parts(left.checked_add(right)?, scale)
	}

	pub fn checked_sub(&self, other: &Self) -> Option<Self> {
		self.checked_add(&other.negate())
	}

	pub fn checked_mul(&self, other: &Self) -> Option<Self> {
		let scale = self.scale.checked_add(other.scale)?;
		if let Some(product) =
			self.unscaled.checked_mul(other.unscaled).and_then(|unscaled| Self::from_parts(unscaled, scale))
		{
			return Some(product);
		}
		let ((left, left_scale), (right, right_scale)) = (self.normalized(), other.normalized());
		Self::from_parts(left.checked_mul(right)?, left_scale + right_scale)
	}

	pub fn checked_pow(&self, exp: u32) -> Option<Self> {
		let (unscaled, scale) = self.normalized();
		let scale = u8::try_from(u32::from(scale).checked_mul(exp)?).ok()?;
		Self::from_parts(unscaled.checked_pow(exp)?, scale)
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
		Self::from_parts(unscaled, scale)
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
		Self::from_parts(unscaled, scale)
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
		if scale > u16::from(MAX_DIGITS)
			&& let Some(product) = self.unscaled.checked_mul(other.unscaled)
		{
			let drop = u8::try_from(scale - u16::from(MAX_DIGITS)).unwrap_or(u8::MAX);
			return Self {
				unscaled: unscaled::round_half_up(product, drop),
				scale: MAX_DIGITS,
			};
		}
		Self::saturated(self.is_negative() != other.is_negative(), scale.min(u16::from(MAX_DIGITS)) as u8)
	}

	pub fn saturating_div(&self, other: &Self) -> Self {
		let scale = self.scale.max(other.scale).max(6);
		if other.is_zero() {
			return Self {
				unscaled: i256::ZERO,
				scale,
			};
		}
		self.checked_div(other)
			.unwrap_or_else(|| Self::saturated(self.is_negative() != other.is_negative(), scale))
	}

	pub fn saturating_rem(&self, other: &Self) -> Self {
		if other.is_zero() {
			return Self::zero();
		}
		self.checked_rem(other)
			.unwrap_or_else(|| Self::saturated(self.is_negative(), self.scale.max(other.scale)))
	}

	fn integer(unscaled: i256) -> Self {
		Self {
			unscaled,
			scale: 0,
		}
	}

	fn from_float_text(text: &str) -> Option<Self> {
		let (unscaled, scale) = Parsed::parse(text).ok()?.to_rounded_decimal().ok()?;
		Self::from_parts(unscaled, scale)
	}

	fn exponent_text(&self) -> String {
		format!("{}e-{}", self.unscaled, self.scale)
	}

	fn normalized(&self) -> (i256, u8) {
		let ten = i256::from_i128(10);
		let mut unscaled = self.unscaled;
		let mut scale = self.scale;
		while scale > 0 && unscaled.wrapping_rem(ten) == i256::ZERO {
			unscaled = unscaled.wrapping_div(ten);
			scale -= 1;
		}
		(unscaled, scale)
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

impl From<i8> for Decimal {
	fn from(value: i8) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i16> for Decimal {
	fn from(value: i16) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i32> for Decimal {
	fn from(value: i32) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i64> for Decimal {
	fn from(value: i64) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i128> for Decimal {
	fn from(value: i128) -> Self {
		Self::from_i128(value)
	}
}

impl From<u8> for Decimal {
	fn from(value: u8) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u16> for Decimal {
	fn from(value: u16) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u32> for Decimal {
	fn from(value: u32) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u64> for Decimal {
	fn from(value: u64) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u128> for Decimal {
	fn from(value: u128) -> Self {
		Self::from_u128(value)
	}
}

impl From<f32> for Decimal {
	fn from(value: f32) -> Self {
		if !value.is_finite() {
			return Self::zero();
		}
		Self::from_f32(value).unwrap_or_else(|| Self::saturated(value < 0.0, 0))
	}
}

impl From<f64> for Decimal {
	fn from(value: f64) -> Self {
		if !value.is_finite() {
			return Self::zero();
		}
		Self::from_f64(value).unwrap_or_else(|| Self::saturated(value < 0.0, 0))
	}
}

impl Serialize for Decimal {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.collect_str(self)
	}
}

struct DecimalVisitor;

impl<'de> Visitor<'de> for DecimalVisitor {
	type Value = Decimal;

	fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
		formatter.write_str("a decimal number as a string")
	}

	fn visit_str<E>(self, value: &str) -> Result<Decimal, E>
	where
		E: de::Error,
	{
		Decimal::parse(value).map_err(|error| E::custom(format!("invalid decimal {value:?}: {error:?}")))
	}
}

impl<'de> Deserialize<'de> for Decimal {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		deserializer.deserialize_str(DecimalVisitor)
	}
}

#[cfg(test)]
pub mod tests;
