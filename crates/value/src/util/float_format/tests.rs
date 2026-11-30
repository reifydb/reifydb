// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{f32, f64};

use super::*;

#[test]
fn test_format_f64_special_values() {
	assert_eq!(format_f64(<f64>::INFINITY), "inf");
	assert_eq!(format_f64(<f64>::NEG_INFINITY), "-inf");
	assert_eq!(format_f64(<f64>::NAN), "NaN");
	assert_eq!(format_f64(0.0), "0");
	assert_eq!(format_f64(-0.0), "0");
}

#[test]
#[allow(clippy::approx_constant)]
fn test_format_f64_small_values() {
	assert_eq!(format_f64(1.0), "1");
	assert_eq!(format_f64(-1.0), "-1");
	assert_eq!(format_f64(3.14), "3.14");
	assert_eq!(format_f64(0.1), "0.1");
	assert_eq!(format_f64(42.0), "42");
}

#[test]
fn test_format_f64_15_sig_digits() {
	let e = f64::consts::E;
	let s = format_f64(e);
	assert!(count_significant_digits(&s) <= 15, "got: {}", s);
}

#[test]
fn test_format_f64_preserves_short_values() {
	assert_eq!(format_f64(1.5), "1.5");
	assert_eq!(format_f64(100.0), "100");
	assert_eq!(format_f64(0.001), "0.001");
	assert_eq!(format_f64(123456789012345.0), "123456789012345");
}

#[test]
fn test_format_f64_large_values() {
	assert_eq!(format_f64(1e15), "1000000000000000");
	let v = 1.234567890123456e10;
	let s = format_f64(v);
	assert!(count_significant_digits(&s) <= 15, "got: {}", s);
}

#[test]
fn test_format_f64_very_small_values() {
	let v = 1e-10;
	let s = format_f64(v);
	assert!(count_significant_digits(&s) <= 15, "got: {}", s);
}

#[test]
fn test_format_f64_negative() {
	let v = -f64::consts::PI;
	let s = format_f64(v);
	assert!(s.starts_with('-'));
	assert!(count_significant_digits(&s) <= 15, "got: {}", s);
}

#[test]
fn test_format_f32_special_values() {
	assert_eq!(format_f32(<f32>::INFINITY), "inf");
	assert_eq!(format_f32(<f32>::NEG_INFINITY), "-inf");
	assert_eq!(format_f32(<f32>::NAN), "NaN");
	assert_eq!(format_f32(0.0f32), "0");
	assert_eq!(format_f32(-0.0f32), "0");
}

#[test]
#[allow(clippy::approx_constant)]
fn test_format_f32_small_values() {
	assert_eq!(format_f32(1.0f32), "1");
	assert_eq!(format_f32(3.14f32), "3.14");
	assert_eq!(format_f32(0.1f32), "0.1");
}

#[test]
fn test_format_f32_7_sig_digits() {
	let v = f32::consts::E;
	let s = format_f32(v);
	assert!(count_significant_digits(&s) <= 7, "got: {}", s);
}

#[test]
fn test_count_significant_digits() {
	assert_eq!(count_significant_digits("0"), 0);
	assert_eq!(count_significant_digits("1"), 1);
	assert_eq!(count_significant_digits("3.14"), 3);
	assert_eq!(count_significant_digits("0.001"), 1);
	assert_eq!(count_significant_digits("100"), 3);
	assert_eq!(count_significant_digits("-3.14"), 3);
	assert_eq!(count_significant_digits("2.718281828459045"), 16);
	assert_eq!(count_significant_digits("2.7182818284590455"), 17);
}

#[test]
fn test_format_f64_cross_platform_equivalence() {
	let values =
		[f64::consts::E, f64::consts::PI, f64::consts::LN_2, f64::consts::SQRT_2, 1.0f64 / 3.0, 2.0f64.sqrt()];
	for v in values {
		let s = format_f64(v);
		assert!(
			count_significant_digits(&s) <= 15,
			"value {} formatted as {} has {} sig digits",
			v,
			s,
			count_significant_digits(&s)
		);
	}
}

#[test]
fn test_no_trailing_zeros() {
	let v = 1.2f64;
	let s = format_f64(v);
	assert!(!s.ends_with('0') || s == "0", "got: {}", s);
}
