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
fn test_iter() {
	let engine = test_multi();
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!(1), as_values!(1))]).unwrap();
	txn.set(vec![(as_key!(2), as_values!(2))]).unwrap();
	txn.set(vec![(as_key!(3), as_values!(3))]).unwrap();
	txn.commit().unwrap();

	let txn = engine.begin_query(engine.generate_transaction_id()).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();

	for (expected, tv) in (1..=3).rev().zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
	}

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=3).zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
	}
}

#[test]
fn test_iter2() {
	let engine = test_multi();
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!(1), as_values!(1))]).unwrap();
	txn.set(vec![(as_key!(2), as_values!(2))]).unwrap();
	txn.set(vec![(as_key!(3), as_values!(3))]).unwrap();

	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=3).rev().zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 1);
	}

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=3).zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 1);
	}
	txn.commit().unwrap();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!(4), as_values!(4))]).unwrap();
	txn.set(vec![(as_key!(5), as_values!(5))]).unwrap();
	txn.set(vec![(as_key!(6), as_values!(6))]).unwrap();

	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=6).rev().zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 2);
	}

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=6).zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 2);
	}
}

#[test]
fn test_iter3() {
	let engine = test_multi();
	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!(4), as_values!(4))]).unwrap();
	txn.set(vec![(as_key!(5), as_values!(5))]).unwrap();
	txn.set(vec![(as_key!(6), as_values!(6))]).unwrap();

	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (4..=6).rev().zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 1);
	}

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (4..=6).zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 1);
	}

	txn.commit().unwrap();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(as_key!(1), as_values!(1))]).unwrap();
	txn.set(vec![(as_key!(2), as_values!(2))]).unwrap();
	txn.set(vec![(as_key!(3), as_values!(3))]).unwrap();

	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=6).rev().zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 2);
	}

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	for (expected, tv) in (1..=6).zip(items) {
		assert_eq!(tv.key, as_key!(expected));
		assert_eq!(tv.bytes, as_values!(expected));
		assert_eq!(tv.version, 2);
	}
}

#[test]
fn test_iter_edge_case() {
	// Version layout the reads below are checked against: a3, a2, b4 (del), b3, c2, c1.
	let engine = test_multi();

	// c1
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(as_key!(3), as_values!(31u64))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(2, engine.version().unwrap());
	}

	// a2, c2
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(as_key!(1), as_values!(12u64))]).unwrap();
		txn.set(vec![(as_key!(3), as_values!(32u64))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(3, engine.version().unwrap());
	}

	// b3
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(as_key!(1), as_values!(13u64))]).unwrap();
		txn.set(vec![(as_key!(2), as_values!(23u64))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(4, engine.version().unwrap());
	}

	// b4, c4(remove) (uncommitted)
	let mut txn4 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn4.set(vec![(as_key!(2), as_values!(24u64))]).unwrap();
	txn4.remove(&system_ctx(), vec![(as_key!(3), None)]).unwrap();
	assert_eq!(4, engine.version().unwrap());

	// b4 (remove)
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.remove(&system_ctx(), vec![(as_key!(2), None)]).unwrap();
		txn.commit().unwrap();
		assert_eq!(5, engine.version().unwrap());
	}

	let check_iter =
		|items: Vec<reifydb_core::interface::store::MultiVersionRow<reifydb_model::key::any::TaggedKey>>,
		 expected: &[u64]| {
			let mut i = 0;
			for r in items {
				assert_eq!(expected[i], from_bytes!(u64, &r.bytes), "read_vs={}", r.version);
				i += 1;
			}
			assert_eq!(expected.len(), i);
		};

	let check_rev_iter =
		|items: Vec<reifydb_core::interface::store::MultiVersionRow<reifydb_model::key::any::TaggedKey>>,
		 expected: &[u64]| {
			let mut i = 0;
			for r in items {
				assert_eq!(expected[i], from_bytes!(u64, &r.bytes), "read_vs={}", r.version);
				i += 1;
			}
			assert_eq!(expected.len(), i);
		};

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[32, 13]);
	let items: Vec<_> = txn4
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[24, 13]);

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[13, 32]);
	let items: Vec<_> = txn4
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[13, 24]);

	txn.read_as_of_version_inclusive(CommitVersion(4)).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[32, 23, 13]);
	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[13, 23, 32]);

	txn.read_as_of_version_inclusive(CommitVersion(3)).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[32, 12]);
	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[12, 32]);

	txn.read_as_of_version_inclusive(CommitVersion(2)).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[31]);
	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[31]);
}

#[test]
fn test_iter_edge_case2() {
	// Version layout the reads below are checked against: a2, a3, b4 (del), b3, c2, c1.
	let engine = test_multi();

	// c1
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(as_key!(3), as_values!(31u64))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(2, engine.version().unwrap());
	}

	// a2, c2
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(as_key!(1), as_values!(12u64))]).unwrap();
		txn.set(vec![(as_key!(3), as_values!(32u64))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(3, engine.version().unwrap());
	}

	// b3
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.set(vec![(as_key!(1), as_values!(13u64))]).unwrap();
		txn.set(vec![(as_key!(2), as_values!(23u64))]).unwrap();
		txn.commit().unwrap();
		assert_eq!(4, engine.version().unwrap());
	}

	// b4 (remove)
	{
		let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
		txn.remove(&system_ctx(), vec![(as_key!(2), None)]).unwrap();
		txn.commit().unwrap();
		assert_eq!(5, engine.version().unwrap());
	}

	let check_iter =
		|items: Vec<reifydb_core::interface::store::MultiVersionRow<reifydb_model::key::any::TaggedKey>>,
		 expected: &[u64]| {
			let mut i = 0;
			for r in items {
				assert_eq!(expected[i], from_bytes!(u64, &r.bytes));
				i += 1;
			}
			assert_eq!(expected.len(), i);
		};

	let check_rev_iter =
		|items: Vec<reifydb_core::interface::store::MultiVersionRow<reifydb_model::key::any::TaggedKey>>,
		 expected: &[u64]| {
			let mut i = 0;
			for r in items {
				assert_eq!(expected[i], from_bytes!(u64, &r.bytes));
				i += 1;
			}
			assert_eq!(expected.len(), i);
		};

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[32, 13]);
	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[13, 32]);

	txn.read_as_of_version_inclusive(CommitVersion(4)).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[32, 23, 13]);

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[13, 23, 32]);

	txn.read_as_of_version_inclusive(CommitVersion(3)).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[32, 12]);

	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[12, 32]);

	txn.read_as_of_version_inclusive(CommitVersion(2)).unwrap();
	let items: Vec<_> = txn
		.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_iter(items, &[31]);
	let items: Vec<_> = txn
		.range_rev(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	check_rev_iter(items, &[31]);
}
