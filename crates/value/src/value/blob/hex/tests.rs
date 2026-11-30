// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::fragment::Fragment;

#[test]
fn test_from_hex() {
	let blob = Blob::from_hex(Fragment::testing("48656c6c6f")).unwrap();
	assert_eq!(blob.as_bytes(), b"Hello");
}

#[test]
fn test_from_hex_with_prefix() {
	let blob = Blob::from_hex(Fragment::testing("0x48656c6c6f")).unwrap();
	assert_eq!(blob.as_bytes(), b"Hello");

	let blob = Blob::from_hex(Fragment::testing("0X48656c6c6f")).unwrap();
	assert_eq!(blob.as_bytes(), b"Hello");
}

#[test]
fn test_from_hex_empty() {
	let blob = Blob::from_hex(Fragment::testing("")).unwrap();
	assert_eq!(blob.as_bytes(), b"");
}

#[test]
fn test_from_hex_invalid() {
	let result = Blob::from_hex(Fragment::testing("xyz"));
	assert!(result.is_err());

	let result = Blob::from_hex(Fragment::testing("48656c6c6"));
	assert!(result.is_err());
}

#[test]
fn test_to_hex() {
	let blob = Blob::new(b"Hello".to_vec());
	assert_eq!(blob.to_hex(), "0x48656c6c6f");
}

#[test]
fn test_hex_roundtrip() {
	let original = b"Hello, World! \x00\x01\x02\xFF";
	let blob = Blob::new(original.to_vec());
	let hex_str = blob.to_hex();
	let decoded = Blob::from_hex(Fragment::testing(&hex_str)).unwrap();
	assert_eq!(decoded.as_bytes(), original);
}
