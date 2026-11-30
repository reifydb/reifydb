// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::fragment::Fragment;

#[test]
fn test_from_utf8() {
	let blob = Blob::from_utf8(Fragment::testing("Hello, World!"));
	assert_eq!(blob.as_bytes(), b"Hello, World!");
}

#[test]
fn test_from_utf8_unicode() {
	let blob = Blob::from_utf8(Fragment::testing("Hello, 世界! 🦀"));
	assert_eq!(blob.as_bytes(), "Hello, 世界! 🦀".as_bytes());
}

#[test]
fn test_from_utf8_empty() {
	let blob = Blob::from_utf8(Fragment::testing(""));
	assert_eq!(blob.as_bytes(), b"");
}

#[test]
fn test_to_utf8() {
	let blob = Blob::new("Hello, 世界!".as_bytes().to_vec());
	assert_eq!(blob.to_utf8().unwrap(), "Hello, 世界!");
}

#[test]
fn test_to_utf8_invalid() {
	let blob = Blob::new(vec![0xFF, 0xFE]);
	assert!(blob.to_utf8().is_err());
}

#[test]
fn test_to_utf8_lossy() {
	let blob = Blob::new("Hello, 世界!".as_bytes().to_vec());
	assert_eq!(blob.to_utf8_lossy(), "Hello, 世界!");

	let invalid_blob = Blob::new(vec![0xFF, 0xFE]);
	let lossy = invalid_blob.to_utf8_lossy();
	assert!(lossy.contains('�'));
}

#[test]
fn test_from_str() {
	let blob = Blob::from_str(Fragment::testing("Hello!"));
	assert_eq!(blob.as_bytes(), b"Hello!");
}

#[test]
fn test_utf8_roundtrip() {
	let original = "Hello, 世界! 🦀 Test with emojis and unicode";
	let blob = Blob::from_utf8(Fragment::testing(original));
	let decoded = blob.to_utf8().unwrap();
	assert_eq!(decoded, original);
}
