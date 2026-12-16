// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_codec::key::serializer::KeySerializer;
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
};

const WIDTHS: [(u8, usize); 2] = [(38, 16), (76, 32)];

fn nines(digits: u8) -> I256 {
	(0..digits)
		.fold(I256::ZERO, |acc, _| acc.wrapping_mul(I256::new(10)).wrapping_add(I256::ONE))
		.wrapping_mul(I256::new(9))
}

fn signed_ladder(precision: u8) -> Vec<I256> {
	let max = nines(precision);
	let mut ladder = vec![
		max.wrapping_neg(),
		I256::new(-256),
		I256::new(-255),
		I256::MINUS_ONE,
		I256::ZERO,
		I256::ONE,
		I256::new(255),
		I256::new(256),
		max,
	];
	if precision > 38 {
		ladder.insert(1, I256::new(i128::MIN).wrapping_sub(I256::ONE));
		ladder.insert(2, I256::new(i128::MIN));
		let len = ladder.len();
		ladder.insert(len - 1, I256::new(i128::MAX));
		ladder.insert(len, I256::new(i128::MAX).wrapping_add(I256::ONE));
	}
	ladder
}

fn decimal_key(value: &Decimal, precision: u8, scale: u8) -> Vec<u8> {
	let mut s = KeySerializer::new();
	s.extend_decimal(value, Precision::new(precision), Scale::new(scale)).unwrap();
	s.finish().to_vec()
}

fn assert_descending(label: &str, keys: &[Vec<u8>]) {
	for (i, pair) in keys.windows(2).enumerate() {
		assert!(pair[1] < pair[0], "{label}: key {} must encode smaller than key {i}", i + 1);
	}
}

#[test]
fn decimal_keys_sort_descending_across_the_sign_at_both_widths() {
	for (precision, _) in WIDTHS {
		// Order must follow value across signs and scales, otherwise min/max picks the wrong row.
		let values: Vec<Decimal> = signed_ladder(precision)
			.into_iter()
			.map(|v| Decimal::from_parts(v, 2, Precision::MAX).unwrap())
			.chain([Decimal::parse("0.5").unwrap()])
			.collect();
		let mut sorted = values.clone();
		sorted.sort();
		let keys: Vec<Vec<u8>> = sorted.iter().map(|v| decimal_key(v, precision, 2)).collect();
		assert_descending(&format!("decimal({precision}, 2)"), &keys);
		for (value, key) in sorted.iter().zip(&keys) {
			for twin in [Some(value.normalize()), value.rescale(value.scale() + 1)].into_iter().flatten() {
				assert_eq!(
					&decimal_key(&twin, precision, 2),
					key,
					"decimal({precision}, 2): {value} and {twin} at scale {} must share one key",
					twin.scale()
				);
			}
		}
	}
}

#[test]
fn a_value_wider_than_the_key_precision_is_refused() {
	// Silently truncating 1000 into a precision 3 key would collide it with another value.
	let mut s = KeySerializer::new();
	assert!(s.extend_decimal(&Decimal::parse("1.25").unwrap(), Precision::new(10), Scale::new(1)).is_err());
}

#[test]
fn a_decimal_key_is_the_sign_exponent_and_digit_bytes_complemented() {
	// Stored keys outlive the code, so the sign byte, biased exponent, digit bytes and terminator must never drift.
	let key = decimal_key(&Decimal::parse("1.5").unwrap(), 76, 1);
	assert_eq!(key, vec![!0x03u8, !0x80u8, !0x01u8, !0x02u8, !0x06u8, !0x00u8]);
}
