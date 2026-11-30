// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_blob_from_bytes() {
	let data = vec![0xDE, 0xAD, 0xBE, 0xEF];
	let blob = Blob::new(data.clone());
	assert_eq!(blob.as_bytes(), &data);
	assert_eq!(blob.len(), 4);
	assert!(!blob.is_empty());
}

#[test]
fn test_blob_from_slice() {
	let data = [0xCA, 0xFE, 0xBA, 0xBE];
	let blob = Blob::from_slice(&data);
	assert_eq!(blob.as_bytes(), &data);
}

#[test]
fn test_blob_deref() {
	let blob = Blob::new(vec![1, 2, 3]);
	let bytes: &[u8] = &blob;
	assert_eq!(bytes, &[1, 2, 3]);
}

#[test]
fn test_blob_conversions() {
	let data = vec![0xFF, 0x00, 0xFF];
	let blob = Blob::from(data.clone());
	let bytes: Vec<u8> = blob.into();
	assert_eq!(bytes, data);
}

#[test]
fn test_blob_display() {
	let blob = Blob::new(vec![0xDE, 0xAD, 0xBE, 0xEF]);
	assert_eq!(format!("{}", blob), "0xdeadbeef");

	let empty_blob = Blob::new(vec![]);
	assert_eq!(format!("{}", empty_blob), "0x");

	let single_byte_blob = Blob::new(vec![0xFF]);
	assert_eq!(format!("{}", single_byte_blob), "0xff");
}
