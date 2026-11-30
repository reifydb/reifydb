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

#[test]
fn is_gap_is_false_for_a_served_chunk() {
	let chunk: ServedChunk<Vec<u8>> = ServedChunk::Served(vec![1, 2, 3]);
	assert!(!chunk.is_gap());
}

#[test]
fn is_gap_is_true_for_a_gap() {
	let chunk: ServedChunk<Vec<u8>> = ServedChunk::Gap;
	assert!(chunk.is_gap());
}

#[test]
fn served_yields_the_batch() {
	let chunk = ServedChunk::Served(vec![7u8, 8]);
	assert_eq!(chunk.served(), Some(vec![7u8, 8]));
}

#[test]
fn served_yields_none_for_a_gap() {
	let chunk: ServedChunk<Vec<u8>> = ServedChunk::Gap;
	assert_eq!(chunk.served(), None);
}
