// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;

use super::*;

fn key(bytes: &[u8]) -> EncodedKey {
	EncodedKey::new(bytes)
}

#[test]
fn new_starts_before_the_first_key_and_unexhausted() {
	let cursor = RangeCursor::new();
	assert_eq!(cursor.last_key(), None);
	assert!(!cursor.is_exhausted());
}

#[test]
fn advance_records_the_key_without_exhausting() {
	let mut cursor = RangeCursor::new();
	cursor.advance(key(b"c"));
	assert_eq!(cursor.last_key(), Some(&key(b"c")));
	assert!(!cursor.is_exhausted());
}

#[test]
fn advance_replaces_the_previous_key() {
	let mut cursor = RangeCursor::new();
	cursor.advance(key(b"c"));
	cursor.advance(key(b"f"));
	assert_eq!(cursor.last_key(), Some(&key(b"f")));
}

#[test]
fn advance_after_finish_leaves_the_scan_exhausted() {
	let mut cursor = RangeCursor::new();
	cursor.finish();
	cursor.advance(key(b"c"));
	assert!(cursor.is_exhausted());
}

#[test]
fn finish_marks_the_scan_exhausted() {
	let mut cursor = RangeCursor::new();
	cursor.finish();
	assert!(cursor.is_exhausted());
}

#[test]
fn finish_keeps_the_last_key_for_attribution() {
	let mut cursor = RangeCursor::new();
	cursor.advance(key(b"f"));
	cursor.finish();
	assert_eq!(cursor.last_key(), Some(&key(b"f")));
}

#[test]
fn reset_clears_both_fields() {
	let mut cursor = RangeCursor::new();
	cursor.advance(key(b"f"));
	cursor.finish();
	cursor.reset();
	assert_eq!(cursor.last_key(), None);
	assert!(!cursor.is_exhausted());
	assert_eq!(cursor, RangeCursor::new());
}
