// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// This file includes and modifies code from the skipdb project (https://github.com/al8n/skipdb),
// originally licensed under the Apache License, Version 2.0.
// Original copyright:
//   Copyright (c) 2024 Al Liu
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use std::sync::Arc;

use reifydb_model::{common::CommitVersion, key::bound::TaggedKeyBoundRange};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::multi::RangeScope;

use super::test_multi;
use crate::{as_key, as_values, from_bytes, multi::transaction::FromRow};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

#[test]
fn test_versions() {
	let engine = test_multi();

	let k0 = as_key!(0);

	for i in 1..10 {
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(k0.clone(), as_values!(i))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(i + 1, engine.version().unwrap());
	}

	for idx in 1i32..10 {
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.read_as_of_version_inclusive(CommitVersion(idx as u64 + 1)).unwrap(); // Read the write committed at version idx + 1.

		let v = idx;
		{
			let tv = txn.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().unwrap();
			assert_eq!(v, from_bytes!(i32, tv.bytes()));
		}

		// A range at this read version must collapse to one row, not every historical version.
		let items: Vec<_> = txn
			.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
			.collect::<Result<Vec<_>, _>>()
			.unwrap();
		let mut count = 0;
		for sv in items {
			assert_eq!(&sv.key, &k0);
			let value = from_bytes!(i32, &sv.bytes);
			assert_eq!(value, idx, "{idx} {:?}", value);
			count += 1;
		}
		assert_eq!(1, count); // should only loop once.

		let items: Vec<_> = txn
			.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
			.collect::<Result<Vec<_>, _>>()
			.unwrap();
		let mut count = 0;
		for sv in items {
			let value = from_bytes!(i32, &sv.bytes);
			assert_eq!(value, idx, "{idx} {:?}", value);
			count += 1;
		}
		assert_eq!(1, count); // should only loop once.
	}

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let sv = txn.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().unwrap();
	let val = from_bytes!(i32, sv.bytes());
	assert_eq!(9, val)
}

#[test]
fn test_as_of_version_bounds() {
	// inclusive(v) sees writes committed at exactly v and exclusive(v) does not; the first commit
	// lands at version 2 (version 1 is the empty genesis snapshot), so the boundary is observable.
	let engine = test_multi();
	let k0 = as_key!(0);

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(k0.clone(), as_values!(1))]).unwrap();
	txn.commit().unwrap();
	let committed_at = engine.version().unwrap();
	assert_eq!(CommitVersion(2), committed_at);

	let mut rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	rx.read_as_of_version_inclusive(committed_at);
	assert_eq!(1, from_bytes!(i32, rx.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().unwrap().bytes()));

	let mut rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	rx.read_as_of_version_inclusive(CommitVersion(committed_at.0 - 1));
	assert!(rx.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().is_none());

	let mut rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	rx.read_as_of_version_exclusive(committed_at);
	assert!(rx.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().is_none());

	let mut rx = engine.begin_query(engine.generate_transaction_id()).unwrap();
	rx.read_as_of_version_exclusive(CommitVersion(committed_at.0 + 1));
	assert_eq!(1, from_bytes!(i32, rx.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().unwrap().bytes()));

	let mut wx = engine.begin_command(engine.generate_transaction_id()).unwrap();
	wx.read_as_of_version_inclusive(committed_at).unwrap();
	assert_eq!(1, from_bytes!(i32, wx.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().unwrap().bytes()));

	let mut wx = engine.begin_command(engine.generate_transaction_id()).unwrap();
	wx.read_as_of_version_exclusive(committed_at);
	assert!(wx.get(&system_ctx(), &[k0.clone()]).unwrap().pop().flatten().is_none());
}
