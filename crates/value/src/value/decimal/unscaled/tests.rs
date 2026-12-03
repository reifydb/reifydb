// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn parse(text: &str) -> Result<(i256, u8), ParseError> {
	Parsed::parse(text)?.to_decimal()
}

#[test]
fn maximum_is_seventy_six_nines_and_minimum_is_its_negation() {
	assert_eq!(MAX.to_string(), "9".repeat(76));
	assert_eq!(MIN.to_string(), format!("-{}", "9".repeat(76)));
	assert!(in_range(MAX) && in_range(MIN));
	assert!(!in_range(MAX.wrapping_add(i256::ONE)));
	assert!(!in_range(MIN.wrapping_sub(i256::ONE)));
}

#[test]
fn digits_counts_the_magnitude_and_zero_has_one() {
	assert_eq!(digits(i256::ZERO), 1);
	assert_eq!(digits(i256::from_i128(9)), 1);
	assert_eq!(digits(i256::from_i128(10)), 2);
	assert_eq!(digits(i256::from_i128(-99)), 2);
	assert_eq!(digits(i256::from_i128(-100)), 3);
	assert_eq!(digits(MAX), 76);
	assert_eq!(digits(MIN), 76);
	assert_eq!(digits(MAX.wrapping_add(i256::ONE)), 77);
	assert_eq!(digits(i256::MIN), 77, "the one magnitude i256 cannot negate still has 77 digits");
	assert_eq!(digits(i256::MAX), 77);
}

#[test]
fn next_digit_never_overflows_at_the_widest_divisor() {
	let remainder = MAX.wrapping_sub(i256::ONE);
	assert!(remainder.checked_mul(TEN).is_none(), "precondition: ten times the remainder overflows");
	let (digit, rest) = next_digit(remainder, MAX);
	assert_eq!(digit, i256::from_i128(9));
	assert_eq!(rest, MAX.wrapping_sub(TEN));
	let (digit, rest) = next_digit(i256::from_i128(2), i256::from_i128(3));
	assert_eq!((digit, rest), (i256::from_i128(6), i256::from_i128(2)));
}

#[test]
fn divide_rounds_half_up_on_the_magnitude() {
	assert_eq!(divide_half_up(i256::from_i128(2), i256::from_i128(3), 2), Some(i256::from_i128(67)));
	assert_eq!(divide_half_up(i256::from_i128(1), i256::from_i128(8), 2), Some(i256::from_i128(13)));
	assert_eq!(divide_half_up(i256::from_i128(1), i256::from_i128(3), 0), Some(i256::ZERO));
	assert_eq!(divide_half_up(i256::ONE, i256::ZERO, 0), None);
	assert_eq!(divide_half_up(MAX, i256::ONE, 1), None);
}

#[test]
fn parse_keeps_the_scale_the_text_carries() {
	assert_eq!(parse("1.50"), Ok((i256::from_i128(150), 2)));
	assert_eq!(parse("-0.120"), Ok((i256::from_i128(-120), 3)));
	assert_eq!(parse("0.00"), Ok((i256::ZERO, 2)));
	assert_eq!(parse("1.23e2"), Ok((i256::from_i128(123), 0)));
	assert_eq!(parse("1e5"), Ok((i256::from_i128(100_000), 0)));
	assert_eq!(parse("1.5E-3"), Ok((i256::from_i128(15), 4)));
	assert_eq!(parse(".5"), Ok((i256::from_i128(5), 1)));
	assert_eq!(parse("5."), Ok((i256::from_i128(5), 0)));
	assert_eq!(parse("+7"), Ok((i256::from_i128(7), 0)));
}

#[test]
fn parse_rejects_bad_text_and_values_past_seventy_six_digits() {
	for text in ["", "-", ".", "e5", "1e", "1.2.3", "abc", "1e+", "--1", "1_000", " 1"] {
		assert_eq!(parse(text), Err(ParseError::Invalid), "{text:?}");
	}
	assert_eq!(parse(&"9".repeat(77)), Err(ParseError::OutOfRange));
	assert_eq!(parse("1e76"), Err(ParseError::OutOfRange));
	assert_eq!(parse(&format!("0.{}1", "0".repeat(76))), Err(ParseError::OutOfRange));
	assert_eq!(parse(&"9".repeat(76)), Ok((MAX, 0)));
	assert_eq!(parse(&format!("0.{}", "0".repeat(80))), Ok((i256::ZERO, 76)));
}

#[test]
fn rounded_decimal_rounds_past_seventy_six_places_half_up() {
	let rounded = |text: &str| Parsed::parse(text).and_then(|parsed| parsed.to_rounded_decimal());
	assert_eq!(rounded("5e-77"), Ok((i256::ONE, 76)));
	assert_eq!(rounded("-5e-77"), Ok((i256::MINUS_ONE, 76)));
	assert_eq!(rounded("4e-77"), Ok((i256::ZERO, 76)));
	assert_eq!(rounded("1e-300"), Ok((i256::ZERO, 76)));
	assert_eq!(rounded("1.5"), Ok((i256::from_i128(15), 1)));
}
