// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use super::*;

fn decimal(text: &str) -> Decimal {
	Decimal::from_str(text).unwrap()
}

#[test]
fn width_switches_to_decimal256_past_precision_thirty_eight() {
	let widest = decimal_array(Precision::MAX, Scale::new(10), [decimal("1.5")]);
	assert_eq!(widest.data_type(), &DataType::Decimal256(76, 10));
	assert_eq!(data_type(Precision::new(38), Scale::new(38)), DataType::Decimal128(38, 38));
	assert_eq!(data_type(Precision::MAX, Scale::MAX), DataType::Decimal256(76, 76));
}

#[test]
fn precision_and_scale_are_read_back_from_the_data_type() {
	let array = decimal_array(Precision::new(12), Scale::new(4), [decimal("-3.25")]);
	assert_eq!(array.precision(), Precision::new(12));
	assert_eq!(array.scale(), Scale::new(4));
	assert_eq!(array.unscaled_at(0), Some(i256::from_i128(-32500)));
	assert_eq!(decimal_as_string(&array, 0), "-3.2500");
}

#[test]
fn decimals_are_rescaled_exactly_to_the_array_scale() {
	let array = decimal_array(Precision::new(10), Scale::new(2), [decimal("1.5"), decimal("-0.25"), decimal("7")]);
	assert_eq!(array.unscaled_values(), [i256::from_i128(150), i256::from_i128(-25), i256::from_i128(700)]);
	assert_eq!(decimals(&array), [decimal("1.50"), decimal("-0.25"), decimal("7.00")]);
	assert_eq!(decimal_get_value(&array, 0).to_string(), "1.50");
}

#[test]
#[should_panic(expected = "does not rescale exactly")]
fn a_decimal_with_more_fraction_digits_than_the_scale_panics() {
	decimal_array(Precision::new(10), Scale::new(2), [decimal("1.555")]);
}

#[test]
#[should_panic(expected = "does not fit precision")]
fn a_value_wider_than_the_precision_panics() {
	decimal_array(Precision::new(2), Scale::new(1), [decimal("100.0")]);
}

#[test]
fn reads_past_the_end_are_none() {
	let dec = decimal_array(Precision::new(5), Scale::new(1), [decimal("0.5")]);
	assert_eq!(decimal_at(&dec, 1), None);
	assert_eq!(decimal_get_value(&dec, 1), Value::none());
	assert_eq!(decimal_as_string(&dec, 1), "none");
}

#[test]
fn equality_compares_values_not_widths() {
	let narrow = decimal_array(Precision::new(10), Scale::new(1), [decimal("1.5"), decimal("-2")]);
	let wide = decimal_array(Precision::new(60), Scale::new(3), [decimal("1.5"), decimal("-2")]);
	assert!(narrow == wide);
	let other = decimal_array(Precision::new(10), Scale::new(1), [decimal("1.5"), decimal("-2.1")]);
	assert!(narrow != other);
	let shorter = decimal_array(Precision::new(10), Scale::new(1), [decimal("1.5")]);
	assert!(narrow != shorter);
}
