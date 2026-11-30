// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn accuracy(text: &str) -> Result<u32, DigestError> {
	parse_accuracy(text)
}

fn percentile(text: &str) -> Result<f64, DigestError> {
	parse_percentile(Fragment::testing(text))
}

#[test]
fn equal_accuracy_literals_give_equal_ppm() {
	for text in ["0.01", "0.010", ".01", "1e-2", "1E-2", "10e-3", "0.0_1", "1_0e-3", "0.0001e2", "0.00001e+3"] {
		assert_eq!(accuracy(text).unwrap(), 10_000, "{text}");
	}
}

#[test]
fn accuracy_is_parsed_without_float_rounding() {
	assert_eq!(accuracy("0.001001").unwrap(), 1_001);
	assert_eq!(accuracy("0.001").unwrap(), 1_000);
	assert_eq!(accuracy("0.1").unwrap(), 100_000);
	assert_eq!(accuracy("0.099999").unwrap(), 99_999);
}

#[test]
fn every_whole_ppm_literal_in_range_parses_exactly() {
	for ppm in 1_000..=100_000u32 {
		assert_eq!(accuracy(&format!("0.{ppm:06}")).unwrap(), ppm);
		assert_eq!(accuracy(&format!("{ppm}e-6")).unwrap(), ppm);
	}
}

#[test]
fn accuracy_with_a_part_below_one_ppm_fails() {
	for text in ["0.0100005", "0.0000005", "-0.0000005", "0.0010001", "1e-7", "1e-99999999999999999999"] {
		assert!(matches!(accuracy(text), Err(DigestError::AccuracyNotWholePpm)), "{text}");
	}
}

#[test]
fn accuracy_outside_range_fails() {
	for text in ["0.5", "1.5", "0.000999", "0.100001", "0", "0.0", "-0.01", "-0", "1", "1e999999999999999999999"] {
		assert!(matches!(accuracy(text), Err(DigestError::AccuracyOutOfRange)), "{text}");
	}
}

#[test]
fn accuracy_that_is_not_a_decimal_number_fails() {
	for text in [
		"", ".", "abc", "nan", "inf", "0x10", "0b1", "0o7", "e5", "1e", "1e+", "1e-", "--0.01", "+0.01",
		"1.2.3", "0.01 ",
	] {
		assert!(matches!(accuracy(text), Err(DigestError::AccuracyNotANumber)), "{text:?}");
	}
}

#[test]
fn percentile_literals_parse() {
	for (text, p) in
		[("0", 0.0), ("1", 1.0), ("0.5", 0.5), (".5", 0.5), ("5e-1", 0.5), ("0.9_9", 0.99), ("1.0", 1.0)]
	{
		assert_eq!(percentile(text).unwrap(), p, "{text}");
	}
}

#[test]
fn percentile_outside_zero_to_one_fails() {
	for text in ["1.5", "-0.5", "1.0000001", "2"] {
		assert!(matches!(percentile(text), Err(DigestError::PercentileOutOfRange)), "{text}");
	}
}

#[test]
fn percentile_that_is_not_a_number_fails() {
	for text in ["nan", "abc", "0x1", "1e999", "--0.5"] {
		assert!(matches!(percentile(text), Err(DigestError::PercentileNotANumber(_))), "{text}");
	}
}
