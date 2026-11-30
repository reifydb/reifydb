// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, convert::TryFrom};

use super::*;

#[test]
fn test_eq_and_ord() {
	let a = OrderedF64::try_from(3.14).unwrap();
	let b = OrderedF64::try_from(3.14).unwrap();
	let c = OrderedF64::try_from(2.71).unwrap();

	assert_eq!(a, b);
	assert!(a > c);
	assert!(c < a);
}

#[test]
fn test_sorting() {
	let mut values = vec![
		OrderedF64::try_from(10.0).unwrap(),
		OrderedF64::try_from(2.0).unwrap(),
		OrderedF64::try_from(5.0).unwrap(),
	];
	values.sort();
	let sorted: Vec<f64> = values.into_iter().map(|v| v.0).collect();
	assert_eq!(sorted, vec![2.0, 5.0, 10.0]);
}

#[test]
fn test_hash_eq() {
	let a = OrderedF64::try_from(1.0).unwrap();
	let b = OrderedF64::try_from(1.0).unwrap();

	let mut set = HashSet::new();
	set.insert(a);
	assert!(set.contains(&b));
}

#[test]
fn test_normalizes_zero() {
	let pos_zero = OrderedF64::try_from(0.0).unwrap();
	let neg_zero = OrderedF64::try_from(-0.0).unwrap();

	assert_eq!(pos_zero, neg_zero);

	let mut set = HashSet::new();
	set.insert(pos_zero);
	assert!(set.contains(&neg_zero));
}

#[test]
fn test_nan_fails() {
	assert!(OrderedF64::try_from(f64::NAN).is_err());
}

#[test]
fn test_negative_less_than_positive() {
	let neg = OrderedF64::try_from(-1.5).unwrap();
	let pos = OrderedF64::try_from(1.5).unwrap();
	assert!(neg < pos);
}

#[test]
fn test_negative_less_than_zero() {
	let neg = OrderedF64::try_from(-0.0001).unwrap();
	let zero = OrderedF64::try_from(0.0).unwrap();
	assert!(neg < zero);
}

#[test]
fn test_sorting_with_negatives() {
	let mut values = vec![
		OrderedF64::try_from(3.14).unwrap(),
		OrderedF64::try_from(-1.5).unwrap(),
		OrderedF64::try_from(0.0).unwrap(),
		OrderedF64::try_from(99999.0).unwrap(),
		OrderedF64::try_from(-100.0).unwrap(),
	];
	values.sort();
	let sorted: Vec<f64> = values.into_iter().map(|v| v.0).collect();
	assert_eq!(sorted, vec![-100.0, -1.5, 0.0, 3.14, 99999.0]);
}
