// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;

use crate::value::constraint::{precision::Precision, scale::Scale};

const TEN: I256 = I256::new(10);

const DIGITS: usize = Precision::MAX.value() as usize;

const LOW_HALF: u128 = u64::MAX as u128;

const POWERS: [I256; DIGITS + 1] = {
	let mut table = [I256::ONE; DIGITS + 1];
	let mut index = 1;
	while index <= DIGITS {
		table[index] = times_ten(table[index - 1]);
		index += 1;
	}
	table
};

pub const DECIMAL128_MAX_PRECISION: u8 = 38;

pub const BEYOND_MAX: I256 = POWERS[DIGITS];

pub const MAX: I256 = minus_one(BEYOND_MAX);

pub const MIN: I256 = negated(MAX);

const fn times_ten(value: I256) -> I256 {
	let (high, low) = value.into_words();
	let low = low as u128;
	let low_low = (low & LOW_HALF) * 10;
	let low_high = (low >> 64) * 10 + (low_low >> 64);
	let next_low = (low_low & LOW_HALF) | (low_high << 64);
	let next_high = (high as u128).wrapping_mul(10).wrapping_add(low_high >> 64);
	I256::from_words(next_high as i128, next_low as i128)
}

const fn minus_one(value: I256) -> I256 {
	let (high, low) = value.into_words();
	match low == 0 {
		true => I256::from_words(high.wrapping_sub(1), -1),
		false => I256::from_words(high, low.wrapping_sub(1)),
	}
}

const fn negated(value: I256) -> I256 {
	let (high, low) = value.into_words();
	let next_low = (!low as u128).wrapping_add(1);
	let carry = (next_low == 0) as i128;
	I256::from_words((!high).wrapping_add(carry), next_low as i128)
}

pub fn to_f64(value: I256, scale: u8) -> f64 {
	let whole = match i128::try_from(value).ok() {
		Some(narrow) => narrow as f64,
		None => {
			let (high, low) = value.into_words();
			high as f64 * 2f64.powi(128) + low as u128 as f64
		}
	};
	whole / 10f64.powi(i32::from(scale))
}

pub fn pow10(exponent: u8) -> Option<I256> {
	POWERS.get(exponent as usize).copied()
}

pub fn in_range(value: I256) -> bool {
	value >= MIN && value <= MAX
}

pub fn checked(value: I256) -> Option<I256> {
	in_range(value).then_some(value)
}

pub fn digits(value: I256) -> u8 {
	if value == I256::MIN {
		return Precision::MAX.value() + 1;
	}
	let magnitude = value.wrapping_abs();
	let count = POWERS.partition_point(|power| *power <= magnitude);
	count.max(1) as u8
}

pub fn upscale(value: I256, by: u8) -> Option<I256> {
	value.checked_mul(pow10(by)?)
}

pub fn round_half_up(value: I256, drop: u8) -> I256 {
	let Some(divisor) = pow10(drop) else {
		return I256::ZERO;
	};
	let magnitude = value.wrapping_abs();
	let mut quotient = magnitude.wrapping_div(divisor);
	let remainder = magnitude.wrapping_rem(divisor);
	if remainder.wrapping_mul(I256::new(2)) >= divisor {
		quotient = quotient.wrapping_add(I256::ONE);
	}
	if value.is_negative() {
		quotient.wrapping_neg()
	} else {
		quotient
	}
}

pub fn next_digit(remainder: I256, divisor: I256) -> (I256, I256) {
	let five = remainder.wrapping_mul(I256::new(5));
	let first = five.wrapping_div(divisor);
	let rest = five.wrapping_sub(first.wrapping_mul(divisor)).wrapping_mul(I256::new(2));
	let (second, rest) = if rest >= divisor {
		(I256::ONE, rest.wrapping_sub(divisor))
	} else {
		(I256::ZERO, rest)
	};
	(first.wrapping_mul(I256::new(2)).wrapping_add(second), rest)
}

pub fn divide_half_up(dividend: I256, divisor: I256, extra_digits: u32) -> Option<I256> {
	let mut quotient = dividend.checked_div(divisor)?;
	let mut remainder = dividend.wrapping_rem(divisor);
	for _ in 0..extra_digits {
		let (digit, rest) = next_digit(remainder, divisor);
		quotient = checked(quotient.checked_mul(TEN)?.checked_add(digit)?)?;
		remainder = rest;
	}
	if next_digit(remainder, divisor).0 >= I256::new(5) {
		quotient = quotient.checked_add(I256::ONE)?;
	}
	checked(quotient)
}

pub fn shifted_remainder(remainder: I256, divisor: I256, shift: u8) -> I256 {
	let mut remainder = remainder;
	for _ in 0..shift {
		remainder = next_digit(remainder, divisor).1;
	}
	remainder
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
	Invalid,
	OutOfRange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
	negative: bool,
	digits: Vec<u8>,
	exponent: i64,
}

impl Parsed {
	pub fn parse(text: &str) -> Result<Self, ParseError> {
		let bytes = text.as_bytes();
		let (negative, rest) = match bytes.first() {
			Some(b'-') => (true, &bytes[1..]),
			Some(b'+') => (false, &bytes[1..]),
			_ => (false, bytes),
		};
		let (mantissa, exponent_text) = match rest.iter().position(|&byte| byte == b'e' || byte == b'E') {
			Some(index) => (&rest[..index], Some(&rest[index + 1..])),
			None => (rest, None),
		};
		let (integer, fraction) = match mantissa.iter().position(|&byte| byte == b'.') {
			Some(index) => (&mantissa[..index], &mantissa[index + 1..]),
			None => (mantissa, &mantissa[mantissa.len()..]),
		};
		if integer.is_empty() && fraction.is_empty() {
			return Err(ParseError::Invalid);
		}
		if !integer.iter().chain(fraction).all(u8::is_ascii_digit) {
			return Err(ParseError::Invalid);
		}
		let exponent = match exponent_text {
			None => 0,
			Some(text) => parse_exponent(text)?,
		};
		let fraction_len = i64::try_from(fraction.len()).map_err(|_| ParseError::OutOfRange)?;
		let exponent = exponent.checked_sub(fraction_len).ok_or(ParseError::OutOfRange)?;
		let digits: Vec<u8> = integer
			.iter()
			.chain(fraction)
			.map(|byte| byte - b'0')
			.skip_while(|&digit| digit == 0)
			.collect();
		Ok(Self {
			negative,
			digits,
			exponent,
		})
	}

	pub fn to_decimal(&self) -> Result<(I256, u8), ParseError> {
		let mut digits = self.digits.as_slice();
		if self.exponent >= 0 {
			let zeros = if digits.is_empty() {
				0
			} else {
				u8::try_from(self.exponent).map_err(|_| ParseError::OutOfRange)?
			};
			let unscaled = self.unscaled(digits)?;
			let unscaled = upscale(unscaled, zeros).ok_or(ParseError::OutOfRange)?;
			return checked(unscaled).map(|unscaled| (unscaled, 0)).ok_or(ParseError::OutOfRange);
		}
		let mut scale = self.exponent.unsigned_abs();
		while scale > Scale::MAX.value() as u64 && digits.last() == Some(&0) {
			digits = &digits[..digits.len() - 1];
			scale -= 1;
		}
		if digits.is_empty() {
			scale = scale.min(Scale::MAX.value() as u64);
		}
		let scale = u8::try_from(scale)
			.ok()
			.filter(|&scale| scale <= Scale::MAX.value())
			.ok_or(ParseError::OutOfRange)?;
		Ok((self.unscaled(digits)?, scale))
	}

	pub fn to_rounded_decimal(&self) -> Result<(I256, u8), ParseError> {
		if self.exponent >= -(Scale::MAX.value() as i64) {
			return self.to_decimal();
		}
		let drop = usize::try_from(-(Scale::MAX.value() as i64) - self.exponent)
			.map_err(|_| ParseError::OutOfRange)?;
		if drop > self.digits.len() {
			return Ok((I256::ZERO, Scale::MAX.value()));
		}
		let kept = &self.digits[..self.digits.len() - drop];
		let round_up = self.digits.get(self.digits.len() - drop).is_some_and(|&digit| digit >= 5);
		let unscaled = self.unscaled(kept)?;
		let unscaled = if round_up {
			let step = if self.negative {
				I256::MINUS_ONE
			} else {
				I256::ONE
			};
			checked(unscaled.wrapping_add(step)).ok_or(ParseError::OutOfRange)?
		} else {
			unscaled
		};
		Ok((unscaled, Scale::MAX.value()))
	}

	fn unscaled(&self, digits: &[u8]) -> Result<I256, ParseError> {
		if digits.len() > Precision::MAX.value() as usize {
			return Err(ParseError::OutOfRange);
		}
		let magnitude = digits
			.iter()
			.fold(I256::ZERO, |acc, &digit| acc.wrapping_mul(TEN).wrapping_add(I256::new(digit as i128)));
		Ok(if self.negative {
			magnitude.wrapping_neg()
		} else {
			magnitude
		})
	}
}

fn parse_exponent(text: &[u8]) -> Result<i64, ParseError> {
	let (negative, digits) = match text.first() {
		Some(b'-') => (true, &text[1..]),
		Some(b'+') => (false, &text[1..]),
		_ => (false, text),
	};
	if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
		return Err(ParseError::Invalid);
	}
	let magnitude = digits.iter().try_fold(0i64, |acc, &digit| {
		acc.checked_mul(10).and_then(|acc| acc.checked_add((digit - b'0') as i64)).ok_or(ParseError::OutOfRange)
	})?;
	Ok(if negative {
		-magnitude
	} else {
		magnitude
	})
}

#[cfg(test)]
mod tests;
