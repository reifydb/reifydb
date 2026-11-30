// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_encode_empty() {
	assert_eq!(encode(b""), "");
}

#[test]
fn test_encode_hello() {
	assert_eq!(encode(b"Hello"), "9Ajdvzr");
}

#[test]
fn test_encode_hello_world() {
	assert_eq!(encode(b"Hello, World!"), "72k1xXWG59fYdzSNoA");
}

#[test]
fn test_encode_leading_zeros() {
	assert_eq!(encode(&[0, 0, 1]), "112");
	assert_eq!(encode(&[0, 0, 0]), "111");
}

#[test]
fn test_decode_empty() {
	assert_eq!(decode("").unwrap(), b"");
}

#[test]
fn test_decode_hello() {
	assert_eq!(decode("9Ajdvzr").unwrap(), b"Hello");
}

#[test]
fn test_decode_hello_world() {
	assert_eq!(decode("72k1xXWG59fYdzSNoA").unwrap(), b"Hello, World!");
}

#[test]
fn test_decode_leading_ones() {
	assert_eq!(decode("112").unwrap(), &[0, 0, 1]);
	assert_eq!(decode("111").unwrap(), &[0, 0, 0]);
}

#[test]
fn test_roundtrip() {
	let data = b"Hello, World! \x00\x01\x02\xFF";
	let encoded = encode(data);
	let decoded = decode(&encoded).unwrap();
	assert_eq!(decoded, data);
}

#[test]
fn test_roundtrip_binary() {
	let data = &[0xde, 0xad, 0xbe, 0xef];
	let encoded = encode(data);
	let decoded = decode(&encoded).unwrap();
	assert_eq!(decoded, data);
}

#[test]
fn test_invalid_character() {
	assert!(decode("0").is_err());
	assert!(decode("O").is_err());
	assert!(decode("I").is_err());
	assert!(decode("l").is_err());
	assert!(decode("invalid!").is_err());
}
