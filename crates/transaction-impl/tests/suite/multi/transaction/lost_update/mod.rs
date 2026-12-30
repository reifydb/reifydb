// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{common::CommitVersion, key::any::TaggedKey};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::multi::transaction::write::MultiWriteTransaction;

use super::test_multi;
use crate::{as_key, as_values, from_bytes, multi::transaction::FromRow};

mod os_threads;

const COUNTER: u64 = 1;
const THREADS: usize = 16;
const ROUNDS: usize = 500;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn read_counter(txn: &mut MultiWriteTransaction, key: &TaggedKey) -> u64 {
	let sv = txn.get(&system_ctx(), &[key.clone()]).unwrap().pop().flatten().unwrap();
	let row = sv.bytes();
	from_bytes!(u64, row)
}

#[test]
fn test_self_cancelling_writer_still_takes_a_commit_version() {
	// Set-then-remove on a never-read key optimizes to zero deltas, which must never gate the commit.
	let key = as_key!(COUNTER);
	let engine = test_multi();

	let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
	txn.set(vec![(key.clone(), as_values!(1u64))]).unwrap();
	txn.remove(&system_ctx(), vec![(key.clone(), None)]).unwrap();

	let version = txn.commit().unwrap();
	assert_ne!(
		version,
		CommitVersion(0),
		"a transaction that wrote a key must take a commit version even when its writes cancel out; \
		 CommitVersion(0) is the nothing-was-written sentinel and returning it means the write set \
		 never reached the oracle"
	);
}

#[test]
fn test_self_cancelling_writer_is_still_validated_against_a_concurrent_writer() {
	// The optimized delta set is empty here, so only the write set can carry this into conflict detection.
	let key = as_key!(COUNTER);
	let engine = test_multi();

	let mut winner = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let mut canceller = engine.begin_command(engine.generate_transaction_id()).unwrap();

	winner.set(vec![(key.clone(), as_values!(1u64))]).unwrap();
	canceller.set(vec![(key.clone(), as_values!(2u64))]).unwrap();
	canceller.remove(&system_ctx(), vec![(key.clone(), None)]).unwrap();

	winner.commit().unwrap();

	let err = canceller.commit().unwrap_err();
	assert!(
		err.to_string().contains("conflict"),
		"both transactions wrote the same key while concurrent, so the second must abort. It \
		 committed instead, which means its write set bypassed the oracle: {err}"
	);
}

#[test]
fn test_lost_update_rejected_when_commits_are_serialized() {
	let key = as_key!(COUNTER);
	let engine = test_multi();

	let mut seed = engine.begin_command(engine.generate_transaction_id()).unwrap();
	seed.set(vec![(key.clone(), as_values!(0u64))]).unwrap();
	seed.commit().unwrap();

	let mut txn1 = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let mut txn2 = engine.begin_command(engine.generate_transaction_id()).unwrap();

	let read1 = read_counter(&mut txn1, &key);
	let read2 = read_counter(&mut txn2, &key);
	assert_eq!(read1, 0);
	assert_eq!(read2, 0);

	txn1.set(vec![(key.clone(), as_values!(read1 + 1))]).unwrap();
	txn2.set(vec![(key.clone(), as_values!(read2 + 1))]).unwrap();

	txn1.commit().unwrap();

	let err = txn2.commit().unwrap_err();
	assert!(
		err.to_string().contains("conflict"),
		"txn2 read the counter that txn1 then overwrote, so letting txn2 commit would discard txn1's \
		 increment. The oracle must abort txn2, but it returned: {err}"
	);

	let mut verify = engine.begin_command(engine.generate_transaction_id()).unwrap();
	assert_eq!(
		read_counter(&mut verify, &key),
		1,
		"exactly one of the two increments may survive when one committer is aborted"
	);
}
