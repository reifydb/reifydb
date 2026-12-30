// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	interface::catalog::id::buffer::QueueId,
	key::{queue::QueueDeduplicationKey, tag::KeyTag},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::{counting::*, single::SingleTransaction};
use reifydb_transaction_impl::single::testing_single_transaction;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn key(name: &str) -> QueueDeduplicationKey {
	QueueDeduplicationKey::new(QueueId(1), name.as_bytes().to_vec())
}

fn read_one(single: &SingleTransaction, name: &str) {
	let key = key(name);
	single.with_command(&system_ctx(), [&key.encode()], |tx| tx.get(&[key.clone()]).map(|_| ())).unwrap();
}

#[test]
fn a_batch_get_counts_every_key_but_one_call() {
	// gets must count keys, otherwise one call of five keys hides a per-row read.
	let counters = Counters::new();
	counters.get_call([KeyTag::Row; 5]);
	let snapshot = counters.snapshot();
	assert_eq!((snapshot.gets, snapshot.get_calls), (5, 1));
	assert_eq!(counters.of(KeyTag::Row).gets, 5);
	assert_eq!(counters.of(KeyTag::Row).get_calls, 1);
}

#[test]
fn a_call_over_two_tags_counts_one_call_on_each_tag() {
	// Per-tag call counts must be exactly one per call touching the tag, or statement tests misread batching.
	let counters = Counters::new();
	counters.get_call([KeyTag::Row, KeyTag::Index, KeyTag::Row]);
	assert_eq!((counters.of(KeyTag::Row).gets, counters.of(KeyTag::Row).get_calls), (2, 1));
	assert_eq!((counters.of(KeyTag::Index).gets, counters.of(KeyTag::Index).get_calls), (1, 1));
	assert_eq!(counters.snapshot().get_calls, 1);
}

#[test]
fn a_snapshot_difference_is_the_work_in_between() {
	// A node's work is the snapshot difference; a wrong field breaks every analyze column.
	let counters = Counters::new();
	counters.range_call();
	let before = counters.snapshot();
	counters.range_call();
	counters.contains_call([KeyTag::Row, KeyTag::Row]);
	counters.get_committed_call([KeyTag::Row]);
	let delta = counters.snapshot() - before;
	assert_eq!(delta.ranges, 1);
	assert_eq!(delta.keys_read(), 3);
}

#[test]
fn a_detached_transaction_counts_nothing() {
	// A detach that leaves counters attached makes later normal runs count.
	let mut single = testing_single_transaction();
	let counters = Counters::new();
	single.attach_counters(counters.clone());
	read_one(&single, "a");
	single.detach_counters();
	read_one(&single, "b");
	assert_eq!(counters.snapshot().get_calls, 1);
}

#[test]
fn every_key_tag_has_a_slot() {
	// The per-tag array is indexed by the tag byte; a tag added past the end must fail here, not panic at run time.
	for byte in 0..=u8::MAX {
		if KeyTag::try_from(byte).is_ok() {
			assert!((byte as usize) < TAG_SLOTS, "key tag {byte:#04x} has no counter slot");
		}
	}
}
