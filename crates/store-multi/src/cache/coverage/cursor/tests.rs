// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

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
