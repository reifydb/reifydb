// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_xxh3_64() {
	let data = b"hello world";

	let hash = xxh3_64(data);
	assert_eq!(hash, xxh3_64(data));
	assert_ne!(hash, xxh3_64(b"different data"));
}

#[test]
fn test_xxh3_128() {
	let data = b"hello world";
	let hash = xxh3_128(data);
	assert_eq!(hash, xxh3_128(data));
	assert_ne!(hash, xxh3_128(b"different data"));
}

#[test]
fn test_hash64_conversions() {
	let value: u64 = 12345;
	let hash = Hash64::from(value);
	assert_eq!(u64::from(hash), value);
}

#[test]
fn test_hash128_conversions() {
	let value: u128 = 123456789;
	let hash = Hash128::from(value);
	assert_eq!(u128::from(hash), value);
}
