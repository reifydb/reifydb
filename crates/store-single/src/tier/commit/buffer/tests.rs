// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};

use super::*;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

#[test]
fn test_memory_backend() {
	let storage = SingleCommitBufferTier::memory();

	storage.set(vec![(EncodedKey::new(b"key"), Some(CowVec::new(b"value".to_vec())))]).unwrap();
	assert_eq!(
		storage.get(&system_ctx(), from_ref(&b"key".as_slice())).unwrap().remove(0).as_deref(),
		Some(b"value".as_slice())
	);
}

#[test]
fn test_range_next_memory() {
	let storage = SingleCommitBufferTier::memory();

	storage.set(vec![
		(EncodedKey::new(b"a"), Some(CowVec::new(b"1".to_vec()))),
		(EncodedKey::new(b"b"), Some(CowVec::new(b"2".to_vec()))),
		(EncodedKey::new(b"c"), Some(CowVec::new(b"3".to_vec()))),
	])
	.unwrap();

	let mut cursor = RangeCursor::new();
	let batch = storage.range_next(&system_ctx(), &mut cursor, Bound::Unbounded, Bound::Unbounded, 100).unwrap();

	assert_eq!(batch.entries.len(), 3);
	assert!(!batch.has_more);
	assert!(cursor.is_exhausted());
}
