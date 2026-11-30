// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	hash::{DefaultHasher, Hash, Hasher},
};

use postcard::{from_bytes, to_stdvec};
use serde_json::{from_str, to_string};

use super::*;

fn dec(text: &str) -> Decimal {
	Decimal::from_str(text).unwrap()
}

fn hash_of(decimal: &Decimal) -> u64 {
	let mut hasher = DefaultHasher::new();
	decimal.hash(&mut hasher);
	hasher.finish()
}

#[test]
fn test_new_decimal_valid() {
	let decimal = Decimal::from_parts(i256::from_i128(12345), 2).unwrap();
	assert_eq!(decimal.to_string(), "123.45");
}

#[test]
fn test_from_str() {
	let decimal = Decimal::from_str("123.45").unwrap();
	assert_eq!(decimal.to_string(), "123.45");
}

#[test]
fn test_comparison() {
	let d1 = Decimal::from_str("123.45").unwrap();
	let d2 = Decimal::from_str("123.46").unwrap();
	let d3 = Decimal::from_str("123.45").unwrap();

	assert!(d1 < d2);
	assert_eq!(d1, d3);
}

#[test]
fn test_display() {
	let decimal = Decimal::from_str("123.45").unwrap();
	assert_eq!(format!("{}", decimal), "123.45");
}

#[test]
fn test_serde_json() {
	let decimal = Decimal::from_str("123.456789").unwrap();
	let json = to_string(&decimal).unwrap();
	assert_eq!(json, "\"123.456789\"");

	let deserialized: Decimal = from_str(&json).unwrap();
	assert_eq!(deserialized, decimal);
}

#[test]
fn test_serde_json_negative() {
	let decimal = Decimal::from_str("-987.654321").unwrap();
	let json = to_string(&decimal).unwrap();
	assert_eq!(json, "\"-987.654321\"");

	let deserialized: Decimal = from_str(&json).unwrap();
	assert_eq!(deserialized, decimal);
}

#[test]
fn test_serde_json_zero() {
	let decimal = Decimal::zero();
	let json = to_string(&decimal).unwrap();
	assert_eq!(json, "\"0\"");

	let deserialized: Decimal = from_str(&json).unwrap();
	assert_eq!(deserialized, decimal);
}

#[test]
fn test_serde_json_zero_with_scale() {
	let decimal = Decimal::from_str("0.00").unwrap();
	let json = to_string(&decimal).unwrap();
	assert_eq!(json, "\"0.00\"");

	let deserialized: Decimal = from_str(&json).unwrap();
	assert_eq!(deserialized, decimal);
	assert_eq!(deserialized.to_string(), "0.00");
}

#[test]
fn test_serde_json_high_precision() {
	let decimal = Decimal::from_str("123456789.123456789123456789").unwrap();
	let json = to_string(&decimal).unwrap();

	let deserialized: Decimal = from_str(&json).unwrap();
	assert_eq!(deserialized, decimal);
}

#[test]
fn test_serde_postcard() {
	let decimal = Decimal::from_str("123.456789").unwrap();
	let encoded = to_stdvec(&decimal).unwrap();

	let decoded: Decimal = from_bytes(&encoded).unwrap();
	assert_eq!(decoded, decimal);
}

#[test]
fn test_serde_postcard_negative() {
	let decimal = Decimal::from_str("-987.654321").unwrap();
	let encoded = to_stdvec(&decimal).unwrap();

	let decoded: Decimal = from_bytes(&encoded).unwrap();
	assert_eq!(decoded, decimal);
}

#[test]
fn test_serde_postcard_zero() {
	let decimal = Decimal::zero();
	let encoded = to_stdvec(&decimal).unwrap();

	let decoded: Decimal = from_bytes(&encoded).unwrap();
	assert_eq!(decoded, decimal);
}

#[test]
fn test_serde_postcard_high_precision() {
	let decimal = Decimal::from_str("123456789.123456789123456789").unwrap();
	let encoded = to_stdvec(&decimal).unwrap();

	let decoded: Decimal = from_bytes(&encoded).unwrap();
	assert_eq!(decoded, decimal);
}

#[test]
fn test_serde_postcard_large_number() {
	let decimal = Decimal::from_str("999999999999999999999999999999.999999999999999999999999").unwrap();
	let encoded = to_stdvec(&decimal).unwrap();

	let decoded: Decimal = from_bytes(&encoded).unwrap();
	assert_eq!(decoded, decimal);
}

#[test]
fn serde_keeps_the_scale_not_only_the_value() {
	for text in ["1.50", "-0.120", "0.00", "7"] {
		let decimal = dec(text);
		let back: Decimal = from_bytes(&to_stdvec(&decimal).unwrap()).unwrap();
		assert_eq!((back.unscaled(), back.scale()), (decimal.unscaled(), decimal.scale()), "{text}");
		let back: Decimal = from_str(&to_string(&decimal).unwrap()).unwrap();
		assert_eq!(back.to_string(), text);
	}
}

#[test]
fn display_prints_exactly_scale_fraction_digits() {
	assert_eq!(Decimal::from_parts(i256::ZERO, 2).unwrap().to_string(), "0.00");
	assert_eq!(Decimal::from_parts(i256::from_i128(5), 3).unwrap().to_string(), "0.005");
	assert_eq!(Decimal::from_parts(i256::from_i128(-5), 3).unwrap().to_string(), "-0.005");
	assert_eq!(Decimal::from_parts(i256::from_i128(-12345), 3).unwrap().to_string(), "-12.345");
	assert_eq!(Decimal::from_parts(i256::from_i128(1000), 0).unwrap().to_string(), "1000");
	assert_eq!(Decimal::from_parts(unscaled::MIN, 76).unwrap().to_string(), format!("-0.{}", "9".repeat(76)));
}

#[test]
fn from_parts_rejects_seventy_seven_digits_and_scales_past_seventy_six() {
	assert!(Decimal::from_parts(unscaled::MAX, 76).is_some());
	assert_eq!(Decimal::from_parts(unscaled::MAX.wrapping_add(i256::ONE), 0), None);
	assert_eq!(Decimal::from_parts(unscaled::MIN.wrapping_sub(i256::ONE), 0), None);
	assert_eq!(Decimal::from_parts(i256::ONE, 77), None);
}

#[test]
fn equality_order_and_hash_ignore_the_scale() {
	assert_eq!(dec("1.5"), dec("1.50"));
	assert_eq!(hash_of(&dec("1.5")), hash_of(&dec("1.500")));
	assert_eq!(dec("0"), dec("0.000"));
	assert_eq!(hash_of(&dec("0")), hash_of(&dec("0.000")));
	assert_eq!(dec("1.5").cmp(&dec("1.50")), Ordering::Equal);
	assert!(dec("-1.51") < dec("-1.5"));
	assert!(dec("0.1") < dec("0.10000000001"));
	assert_ne!(dec("1.5"), dec("15"));
	let set: HashSet<Decimal> = ["1.5", "1.50", "1.500"].iter().map(|s| dec(s)).collect();
	assert_eq!(set.len(), 1);
}

#[test]
fn order_holds_when_rescaling_would_overflow() {
	let huge = Decimal::from_parts(unscaled::MAX, 0).unwrap();
	let tiny = Decimal::from_parts(i256::ONE, 76).unwrap();
	assert!(huge > tiny);
	assert!(huge.negate() < tiny);
	assert!(tiny < huge);
	assert!(tiny > huge.negate());
	assert_ne!(huge, tiny);
}

#[test]
fn from_str_rejects_past_seventy_six_digits_as_out_of_range() {
	assert_eq!(Decimal::from_str(&"1".repeat(77)).unwrap_err().code, "NUMBER_002");
	assert_eq!(Decimal::from_str("1.2.3").unwrap_err().code, "NUMBER_001");
	assert!(Decimal::from_str(&"9".repeat(76)).is_ok());
}

#[test]
fn checked_add_and_sub_use_the_larger_scale() {
	let sum = dec("1.5").checked_add(&dec("2.25")).unwrap();
	assert_eq!((sum.to_string(), sum.scale()), ("3.75".to_string(), 2));
	assert_eq!(dec("1").checked_sub(&dec("0.001")).unwrap().to_string(), "0.999");
	let max = Decimal::from_parts(unscaled::MAX, 0).unwrap();
	assert_eq!(max.checked_add(&Decimal::one()), None);
	assert_eq!(max.negate().checked_sub(&Decimal::one()), None);
	assert_eq!(max.checked_sub(&Decimal::one()).unwrap().digits(), 76);
}

#[test]
fn checked_mul_adds_the_scales() {
	assert_eq!(dec("1.50").checked_mul(&dec("2.0")).unwrap().to_string(), "3.000");
	assert_eq!(dec("-1.5").checked_mul(&dec("1.5")).unwrap().to_string(), "-2.25");
	let wide = Decimal::from_parts(unscaled::pow10(40).unwrap(), 0).unwrap();
	assert_eq!(wide.checked_mul(&wide), None);
	let deep = Decimal::from_parts(i256::ONE, 40).unwrap();
	assert_eq!(deep.checked_mul(&deep), None);
}

#[test]
fn checked_div_uses_at_least_six_places_and_rounds_half_up() {
	assert_eq!(dec("2").checked_div(&dec("3")).unwrap().to_string(), "0.666667");
	assert_eq!(dec("-2").checked_div(&dec("3")).unwrap().to_string(), "-0.666667");
	assert_eq!(dec("3").checked_div(&dec("2")).unwrap().to_string(), "1.500000");
	assert_eq!(dec("1.00000000").checked_div(&dec("4")).unwrap().to_string(), "0.25000000");
	assert_eq!(dec("10").checked_div(&dec("0.001")).unwrap().to_string(), "10000.000000");
	assert_eq!(dec("1").checked_div(&dec("0")), None);
	let huge = Decimal::from_parts(unscaled::pow10(70).unwrap(), 0).unwrap();
	assert_eq!(huge.checked_div(&dec("3")).unwrap().digits(), 76);
	assert_eq!(huge.checked_div(&dec("0.1")), None);
}

#[test]
fn checked_rem_keeps_the_dividend_sign_and_the_larger_scale() {
	assert_eq!(dec("7.5").checked_rem(&dec("2")).unwrap().to_string(), "1.5");
	assert_eq!(dec("-7.5").checked_rem(&dec("2")).unwrap().to_string(), "-1.5");
	assert_eq!(dec("7").checked_rem(&dec("0.3")).unwrap().to_string(), "0.1");
	assert_eq!(dec("7").checked_rem(&dec("0")), None);
	let huge = Decimal::from_parts(unscaled::MAX, 0).unwrap();
	let tenths = Decimal::from_parts(i256::from_i128(3), 1).unwrap();
	assert_eq!(huge.checked_rem(&tenths).unwrap().to_string(), "0.0");
	let small = dec("0.5");
	assert_eq!(small.checked_rem(&huge).unwrap().to_string(), "0.5");
	assert_eq!(dec("-0.5").checked_rem(&huge).unwrap().to_string(), "-0.5");
}

#[test]
fn round_to_scale_rounds_half_away_from_zero() {
	assert_eq!(dec("1.235").round_to_scale(2).unwrap().to_string(), "1.24");
	assert_eq!(dec("-1.235").round_to_scale(2).unwrap().to_string(), "-1.24");
	assert_eq!(dec("1.234").round_to_scale(2).unwrap().to_string(), "1.23");
	assert_eq!(dec("0.125").round_to_scale(2).unwrap().to_string(), "0.13");
	assert_eq!(dec("0.0000001").round_to_scale(2).unwrap().to_string(), "0.00");
	assert_eq!(dec("1.5").round_to_scale(3).unwrap().to_string(), "1.500");
	let max = Decimal::from_parts(unscaled::MAX, 1).unwrap();
	assert_eq!(max.round_to_scale(0), Decimal::from_parts(unscaled::pow10(75).unwrap(), 0), "a carry fits");
	let widest = Decimal::from_parts(unscaled::MAX, 0).unwrap();
	assert_eq!(widest.round_to_scale(1), None, "padding 76 nines with a zero needs a 77th digit");
}

#[test]
fn rescale_refuses_to_drop_fraction_digits() {
	assert_eq!(dec("1.235").rescale(2), None);
	assert_eq!(dec("1.230").rescale(2).unwrap().to_string(), "1.23");
	assert_eq!(dec("1.2").rescale(2).unwrap().to_string(), "1.20");
	assert_eq!(Decimal::from_parts(unscaled::MAX, 0).unwrap().rescale(1), None);
	assert_eq!(dec("1.2").fits(10, 2).unwrap().to_string(), "1.20");
	assert_eq!(dec("123456789.99").fits(10, 2), None);
	assert_eq!(dec("12345678.99").fits(10, 2).unwrap().to_string(), "12345678.99");
	assert_eq!(dec("1.235").fits(10, 2), None);
}

#[test]
fn float_conversions_go_through_the_shortest_text() {
	assert_eq!(Decimal::from_f64(0.1).unwrap().to_string(), "0.1");
	assert_eq!(Decimal::from_f64(-2.5e-3).unwrap().to_string(), "-0.0025");
	assert_eq!(Decimal::from_f64(1e20).unwrap().to_string(), "100000000000000000000");
	assert_eq!(Decimal::from_f64(1e-300).unwrap(), Decimal::zero());
	assert_eq!(Decimal::from_f64(1e80), None);
	assert_eq!(Decimal::from_f64(f64::NAN), None);
	assert_eq!(Decimal::from_f32(1.5f32).unwrap().to_string(), "1.5");
	assert_eq!(Decimal::from(f64::INFINITY), Decimal::zero());
	assert_eq!(Decimal::from(-1e80f64), Decimal::saturated(true, 0));
	assert_eq!(dec("0.1").to_f64(), 0.1);
	assert_eq!(dec("-12.5").to_f32(), -12.5f32);
	assert_eq!(Decimal::from_parts(unscaled::MAX, 0).unwrap().to_f64(), 1e76);
}

#[test]
fn trunc_drops_the_fraction_toward_zero() {
	assert_eq!(dec("3.7").trunc(), i256::from_i128(3));
	assert_eq!(dec("-3.7").trunc(), i256::from_i128(-3));
	assert_eq!(dec("0.999").trunc(), i256::ZERO);
}

#[test]
fn ceil_rounds_toward_positive_infinity_exactly() {
	assert_eq!(dec("3.2").ceil(), i256::from_i128(4));
	assert_eq!(dec("-3.7").ceil(), i256::from_i128(-3));
	assert_eq!(dec("5.000").ceil(), i256::from_i128(5));
	assert_eq!(dec("0.001").ceil(), i256::ONE);
	assert_eq!(dec("-0.001").ceil(), i256::ZERO);
	assert_eq!(dec("12345678901234567890123456789.5").ceil(), dec("12345678901234567890123456790").unscaled());
}

#[test]
fn floor_rounds_toward_negative_infinity_exactly() {
	assert_eq!(dec("3.7").floor(), i256::from_i128(3));
	assert_eq!(dec("-3.2").floor(), i256::from_i128(-4));
	assert_eq!(dec("-5.00").floor(), i256::from_i128(-5));
	assert_eq!(dec("-0.001").floor(), i256::MINUS_ONE);
	assert_eq!(dec("0.001").floor(), i256::ZERO);
	assert_eq!(dec("-12345678901234567890123456789.5").floor(), dec("-12345678901234567890123456790").unscaled());
}

#[test]
fn checked_pow_is_exact_and_refuses_what_does_not_fit() {
	assert_eq!(
		dec("1234567890123456789.25").checked_pow(2),
		Some(dec("1524157875323883675636335943811918915.5625"))
	);
	assert_eq!(dec("2.50").checked_pow(3), Some(dec("15.625")));
	assert_eq!(dec("-1.5").checked_pow(3), Some(dec("-3.375")));
	assert_eq!(dec("7.25").checked_pow(0), Some(Decimal::one()));
	assert_eq!(dec("10").checked_pow(80), None);
	assert_eq!(dec("0.5").checked_pow(200), None);
}

#[test]
fn saturating_ops_clamp_to_seventy_six_nines_with_the_exact_sign() {
	let max = Decimal::from_parts(unscaled::MAX, 0).unwrap();
	let min = max.negate();
	assert_eq!(max.saturating_add(&Decimal::one()), max);
	assert_eq!(min.saturating_add(&Decimal::one().negate()), min);
	assert_eq!(min.saturating_sub(&Decimal::one()), min);
	assert_eq!(max.saturating_sub(&Decimal::one().negate()), max);
	assert_eq!(max.saturating_add(&dec("0.5")), Decimal::saturated(false, 1));
	assert_eq!(max.saturating_mul(&dec("-2")), min);
	assert_eq!(min.saturating_mul(&dec("-2")), max);
	assert_eq!(dec("1").saturating_div(&dec("0")).to_string(), "0.000000");
	assert_eq!(max.saturating_div(&dec("0.5")), Decimal::saturated(false, 6));
	assert_eq!(dec("7").saturating_rem(&dec("0")), Decimal::zero());
	assert_eq!(dec("1.5").saturating_add(&dec("1")).to_string(), "2.5");
}

#[test]
fn saturating_mul_rounds_a_scale_past_seventy_six_instead_of_clamping() {
	let deep = Decimal::from_parts(i256::from_i128(15), 40).unwrap();
	let product = deep.saturating_mul(&deep);
	assert_eq!(product.scale(), 76);
	assert_eq!(product, Decimal::zero());
	let half = Decimal::from_parts(i256::from_i128(5), 40).unwrap();
	let unit = Decimal::from_parts(i256::ONE, 37).unwrap();
	assert_eq!(half.saturating_mul(&unit), Decimal::from_parts(i256::ONE, 76).unwrap());
	assert_eq!(half.negate().saturating_mul(&unit), Decimal::from_parts(i256::MINUS_ONE, 76).unwrap());
}
