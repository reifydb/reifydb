// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_encode() {
	assert_eq!(encode(b"Hello"), "48656c6c6f");
	assert_eq!(encode(b""), "");
	assert_eq!(encode(&[0x00, 0xFF, 0x42]), "00ff42");
}

#[test]
fn test_decode() {
	assert_eq!(decode("48656c6c6f").unwrap(), b"Hello");
	assert_eq!(decode("48656C6C6F").unwrap(), b"Hello");
	assert_eq!(decode("").unwrap(), b"");
	assert_eq!(decode("00ff42").unwrap(), vec![0x00, 0xFF, 0x42]);
}

#[test]
fn test_decode_errors() {
	assert!(decode("xyz").is_err());
	assert!(decode("48656c6c6").is_err());
}

#[test]
fn test_roundtrip() {
	let data = b"Hello, World! \x00\x01\x02\xFF";
	let encoded = encode(data);
	let decoded = decode(&encoded).unwrap();
	assert_eq!(decoded, data);
}
