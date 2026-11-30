// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::fragment::Fragment;

#[test]
fn test_from_b64() {
	let blob = Blob::from_b64(Fragment::testing("SGVsbG8=")).unwrap();
	assert_eq!(blob.as_bytes(), b"Hello");
}

#[test]
fn test_from_b64_no_padding() {
	let blob = Blob::from_b64(Fragment::testing("SGVsbG8")).unwrap();
	assert_eq!(blob.as_bytes(), b"Hello");
}

#[test]
fn test_from_b64_empty() {
	let blob = Blob::from_b64(Fragment::testing("")).unwrap();
	assert_eq!(blob.as_bytes(), b"");
}

#[test]
fn test_from_b64_invalid() {
	let result = Blob::from_b64(Fragment::testing("!!!invalid!!!"));
	assert!(result.is_err());
}

#[test]
fn test_from_b64url() {
	let blob = Blob::from_b64url(Fragment::testing("SGVsbG8")).unwrap();
	assert_eq!(blob.as_bytes(), b"Hello");
}

#[test]
fn test_from_b64url_invalid() {
	let result = Blob::from_b64url(Fragment::testing("SGVsbG8="));
	assert!(result.is_err());
}

#[test]
fn test_to_b64() {
	let blob = Blob::new(b"Hello".to_vec());
	assert_eq!(blob.to_b64(), "SGVsbG8=");
}

#[test]
fn test_to_b64url() {
	let blob = Blob::new(b"Hello".to_vec());
	assert_eq!(blob.to_b64url(), "SGVsbG8");
}

#[test]
fn test_b64_roundtrip() {
	let original = b"Hello, World! \x00\x01\x02\xFF";
	let blob = Blob::new(original.to_vec());
	let b64_str = blob.to_b64();
	let decoded = Blob::from_b64(Fragment::testing(&b64_str)).unwrap();
	assert_eq!(decoded.as_bytes(), original);
}

#[test]
fn test_b64url_roundtrip() {
	let original = b"Hello, World! \x00\x01\x02\xFF";
	let blob = Blob::new(original.to_vec());
	let b64url_str = blob.to_b64url();
	let decoded = Blob::from_b64url(Fragment::testing(&b64url_str)).unwrap();
	assert_eq!(decoded.as_bytes(), original);
}
