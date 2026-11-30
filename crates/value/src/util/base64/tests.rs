// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_encode_standard() {
	assert_eq!(Engine::STANDARD.encode(b"Hello"), "SGVsbG8=");
	assert_eq!(Engine::STANDARD.encode(b"Hello, World!"), "SGVsbG8sIFdvcmxkIQ==");
	assert_eq!(Engine::STANDARD.encode(b""), "");
}

#[test]
fn test_encode_no_pad() {
	assert_eq!(Engine::STANDARD_NO_PAD.encode(b"Hello"), "SGVsbG8");
	assert_eq!(Engine::STANDARD_NO_PAD.encode(b"Hello, World!"), "SGVsbG8sIFdvcmxkIQ");
}

#[test]
fn test_decode_standard() {
	assert_eq!(Engine::STANDARD.decode("SGVsbG8=").unwrap(), b"Hello");
	assert_eq!(Engine::STANDARD.decode("SGVsbG8").unwrap(), b"Hello");
	assert_eq!(Engine::STANDARD.decode("").unwrap(), b"");
}

#[test]
fn test_roundtrip() {
	let data = b"Hello, World! \x00\x01\x02\xFF";
	let encoded = Engine::STANDARD.encode(data);
	let decoded = Engine::STANDARD.decode(&encoded).unwrap();
	assert_eq!(decoded, data);
}

#[test]
fn test_invalid_padding() {
	assert!(Engine::STANDARD.decode("SGVsbG8===").is_err());
	assert!(Engine::STANDARD.decode("SGVsbG8====").is_err());

	assert!(Engine::STANDARD.decode("SGVs=bG8=").is_err());

	assert!(Engine::STANDARD.decode("SGVsbG8=X").is_err());

	assert!(Engine::STANDARD.decode("SGVsbG8==").is_err());

	assert!(Engine::STANDARD.decode("SGVsbG8=").is_ok());
	assert!(Engine::STANDARD.decode("SGVsbA==").is_ok());
	assert!(Engine::STANDARD.decode("SGVs").is_ok());
}
