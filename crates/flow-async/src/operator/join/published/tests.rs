// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{interface::catalog::flow::OperatorId, state::timer::StateStore};
use reifydb_testing::engine::TestEngine;
use reifydb_value::util::{cowvec::CowVec, hash::Hash128};

use super::*;
use crate::{
	operator::host::TxnHostContext,
	transaction::{deferred::DeferredTransaction, tests::FlowTxn},
};

const NODE: OperatorId = OperatorId(90);

fn group() -> GroupId {
	GroupId::hashed(Hash128(3))
}

fn ledger() -> PublishedLedger {
	PublishedLedger::new()
}

fn b(txn: &mut DeferredTransaction) -> TxnHostContext<'_, DeferredTransaction> {
	TxnHostContext::new(txn, NODE)
}

fn encoded_bytes(payload: &[u8]) -> EncodedBytes {
	EncodedBytes(CowVec::new(payload.to_vec()))
}

fn rn(v: u64) -> RowNumber {
	RowNumber(v)
}

fn published_order(right: &PublishedRight) -> (u8, u64) {
	match right {
		PublishedRight::Unmatched => (0, 0),
		PublishedRight::Row(number) => (1, number.0),
	}
}

#[test]
fn a_released_pair_reads_back_the_version_it_was_published_against() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let published_against = encoded_bytes(b"v1");

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &published_against).unwrap();
	ledger.stash(&mut b(&mut txn), group(), rn(7), &published_against).unwrap();

	let released = ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).unwrap();
	assert_eq!(released, Some(published_against), "the stashed version must come back verbatim");
}

#[test]
fn a_version_still_live_on_the_right_side_is_not_copied() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &encoded_bytes(b"v1")).unwrap();

	assert_eq!(
		ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).unwrap(),
		None,
		"an un-stashed version must send the caller to the right side rather than duplicate it"
	);
}

#[test]
fn one_stashed_version_serves_every_left_row_that_published_against_it() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let shared = encoded_bytes(b"shared");

	for left in 1..=3u64 {
		ledger.publish(&mut b(&mut txn), group(), rn(left), rn(7), &shared).unwrap();
	}
	ledger.stash(&mut b(&mut txn), group(), rn(7), &shared).unwrap();

	for left in 1..=3u64 {
		assert_eq!(
			ledger.release(&mut b(&mut txn), group(), rn(left), rn(7)).unwrap(),
			Some(shared.clone()),
			"left row {left} must still see the version it published against"
		);
	}
}

#[test]
fn a_pin_outlives_every_reference_and_no_longer() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let content = encoded_bytes(b"v1");
	let version = ContentVersion::of(&content);

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &content).unwrap();
	ledger.publish(&mut b(&mut txn), group(), rn(2), rn(7), &content).unwrap();
	ledger.stash(&mut b(&mut txn), group(), rn(7), &content).unwrap();

	ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();
	let key = ledger.pin_key(group(), rn(7), version);
	assert!(
		b(&mut txn).state_get(from_ref(&key)).unwrap().pop().flatten().is_some(),
		"a version another left row still references must stay"
	);

	ledger.release(&mut b(&mut txn), group(), rn(2), rn(7)).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();
	assert!(
		b(&mut txn).state_get(from_ref(&key)).unwrap().pop().flatten().is_none(),
		"the last release must take the record with it"
	);
}

#[test]
fn two_versions_of_one_right_row_are_pinned_apart() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let first = encoded_bytes(b"v1");
	let second = encoded_bytes(b"v2");

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &first).unwrap();
	ledger.stash(&mut b(&mut txn), group(), rn(7), &first).unwrap();
	ledger.publish(&mut b(&mut txn), group(), rn(2), rn(7), &second).unwrap();
	ledger.stash(&mut b(&mut txn), group(), rn(7), &second).unwrap();

	assert_eq!(ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).unwrap(), Some(first));
	assert_eq!(ledger.release(&mut b(&mut txn), group(), rn(2), rn(7)).unwrap(), Some(second));
}

#[test]
fn republishing_a_left_row_moves_its_reference_to_the_new_version() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let first = encoded_bytes(b"v1");
	let second = encoded_bytes(b"v2");
	let stale = ledger.pin_key(group(), rn(7), ContentVersion::of(&first));

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &first).unwrap();
	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &second).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();

	assert!(
		b(&mut txn).state_get(from_ref(&stale)).unwrap().pop().flatten().is_none(),
		"the version the left row no longer holds must be released"
	);
	assert_eq!(
		ledger.published(&mut b(&mut txn), group(), rn(1))
			.unwrap()
			.into_iter()
			.map(|entry| (entry.right, entry.version))
			.collect::<Vec<_>>(),
		vec![(PublishedRight::Row(rn(7)), ContentVersion::of(&second))],
		"and the pair must now name the version it was republished against"
	);
}

#[test]
fn the_published_set_is_scoped_to_one_left_row() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &encoded_bytes(b"a")).unwrap();
	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(8), &encoded_bytes(b"b")).unwrap();
	ledger.publish(&mut b(&mut txn), group(), rn(2), rn(9), &encoded_bytes(b"c")).unwrap();

	let mut rights: Vec<PublishedRight> = ledger
		.published(&mut b(&mut txn), group(), rn(1))
		.unwrap()
		.into_iter()
		.map(|entry| entry.right)
		.collect();
	rights.sort_by_key(published_order);
	assert_eq!(rights, vec![PublishedRight::Row(rn(7)), PublishedRight::Row(rn(8))]);
	assert_eq!(
		ledger.published(&mut b(&mut txn), group(), rn(2))
			.unwrap()
			.into_iter()
			.map(|entry| entry.right)
			.collect::<Vec<_>>(),
		vec![PublishedRight::Row(rn(9))]
	);
}

#[test]
fn a_release_whose_pin_is_gone_fails_instead_of_answering_no_stashed_bytes() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let content = encoded_bytes(b"v1");

	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &content).unwrap();
	ledger.hold(&ledger.pins, ledger.pin_key(group(), rn(7), ContentVersion::of(&content)), None);

	assert!(ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).is_err());
}

#[test]
fn releasing_a_pair_that_was_never_published_changes_nothing() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();

	assert_eq!(ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).unwrap(), None);
	assert!(ledger.published(&mut b(&mut txn), group(), rn(1)).unwrap().is_empty());
}

#[test]
fn stashing_a_version_nothing_published_against_stores_nothing() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let content = encoded_bytes(b"v1");

	ledger.stash(&mut b(&mut txn), group(), rn(7), &content).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();

	let key = ledger.pin_key(group(), rn(7), ContentVersion::of(&content));
	assert!(b(&mut txn).state_get(from_ref(&key)).unwrap().pop().flatten().is_none());
}

fn forget_stored(txn: &mut DeferredTransaction, keys: &[GroupStateKey]) {
	b(txn).state_remove(keys).unwrap();
	assert!(b(txn).state_get(keys).unwrap().iter().all(Option::is_none), "the stored copy must be gone");
}

#[test]
fn a_read_ahead_ledger_answers_without_reading_the_store_again() {
	// A set or pin the read ahead misses is read one key at a time again, so its stored copy is removed here.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let old = encoded_bytes(b"v1");
	let new = encoded_bytes(b"v2");
	let first = ledger();
	first.publish(&mut b(&mut txn), group(), rn(1), rn(7), &old).unwrap();
	first.publish(&mut b(&mut txn), group(), rn(2), rn(7), &old).unwrap();
	first.stash(&mut b(&mut txn), group(), rn(7), &old).unwrap();
	first.publish_unmatched(&mut b(&mut txn), group(), rn(3)).unwrap();
	first.publish(&mut b(&mut txn), group(), rn(4), rn(8), &new).unwrap();
	first.flush(&mut b(&mut txn)).unwrap();

	let ledger = ledger();
	let rows = [(group(), rn(1)), (group(), rn(2)), (group(), rn(3)), (group(), rn(9))];
	ledger.read_ahead(&mut b(&mut txn), &rows, &[(group(), rn(8), ContentVersion::of(&new))]).unwrap();
	forget_stored(
		&mut txn,
		&[
			ledger.published_key(group(), rn(1)),
			ledger.published_key(group(), rn(2)),
			ledger.published_key(group(), rn(3)),
			ledger.pin_key(group(), rn(7), ContentVersion::of(&old)),
			ledger.pin_key(group(), rn(8), ContentVersion::of(&new)),
		],
	);

	assert_eq!(ledger.release(&mut b(&mut txn), group(), rn(1), rn(7)).unwrap(), Some(old.clone()));
	assert_eq!(ledger.release(&mut b(&mut txn), group(), rn(2), rn(7)).unwrap(), Some(old));
	assert_eq!(ledger.published(&mut b(&mut txn), group(), rn(3)).unwrap()[0].right, PublishedRight::Unmatched);
	assert!(ledger.published(&mut b(&mut txn), group(), rn(9)).unwrap().is_empty());
	ledger.stash(&mut b(&mut txn), group(), rn(8), &new).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();
	let pin = ledger.pin_key(group(), rn(8), ContentVersion::of(&new));
	assert!(
		b(&mut txn).state_get(from_ref(&pin)).unwrap().pop().flatten().is_some(),
		"the pin of a held right row must come from the read ahead, otherwise its stash is dropped"
	);
}

#[test]
fn a_read_ahead_never_replaces_a_change_that_is_not_flushed() {
	// The stored set is older than the one in memory, so taking it back loses the pair just published.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let content = encoded_bytes(b"v1");
	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &content).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();
	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(8), &content).unwrap();

	ledger.read_ahead(&mut b(&mut txn), &[(group(), rn(1)), (group(), rn(2))], &[]).unwrap();

	assert_eq!(ledger.published(&mut b(&mut txn), group(), rn(1)).unwrap().len(), 2);
	ledger.flush(&mut b(&mut txn)).unwrap();
	assert_eq!(self::ledger().published(&mut b(&mut txn), group(), rn(1)).unwrap().len(), 2);
}

#[test]
fn a_flushed_ledger_still_holds_what_it_wrote() {
	// A flush runs after every key, so one that forgets the read ahead makes every later key read again.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let ledger = ledger();
	let content = encoded_bytes(b"v1");
	ledger.publish(&mut b(&mut txn), group(), rn(1), rn(7), &content).unwrap();
	ledger.flush(&mut b(&mut txn)).unwrap();
	let set = ledger.published_key(group(), rn(1));
	forget_stored(&mut txn, from_ref(&set));

	assert_eq!(ledger.published(&mut b(&mut txn), group(), rn(1)).unwrap().len(), 1);
	ledger.flush(&mut b(&mut txn)).unwrap();
	assert!(
		b(&mut txn).state_get(from_ref(&set)).unwrap().pop().flatten().is_none(),
		"a second flush must write only what changed since the first"
	);
}

#[test]
fn a_ledger_used_across_flushes_ends_in_the_same_state_as_a_new_one_per_step() {
	// A stale entry kept over a flush drifts the reference count and a later withdraw fails.
	let steps = |shared: bool| {
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().deferred();
		let mut ledger = ledger();
		let mut seen = Vec::new();
		for (left, content) in [(1, "v1"), (2, "v1"), (1, "v2"), (1, "v2"), (2, "v2"), (1, "v1")] {
			let content = encoded_bytes(content.as_bytes());
			ledger.publish(&mut b(&mut txn), group(), rn(left), rn(7), &content).unwrap();
			ledger.stash(&mut b(&mut txn), group(), rn(7), &content).unwrap();
			ledger.flush(&mut b(&mut txn)).unwrap();
			if !shared {
				ledger = self::ledger();
			}
			seen.push(ledger.published(&mut b(&mut txn), group(), rn(left)).unwrap());
		}
		let released: Vec<_> = [1, 2]
			.map(|left| ledger.release(&mut b(&mut txn), group(), rn(left), rn(7)).unwrap())
			.into_iter()
			.collect();
		ledger.flush(&mut b(&mut txn)).unwrap();
		let pins = ["v1", "v2"].map(|content| {
			let version = ContentVersion::of(&encoded_bytes(content.as_bytes()));
			b(&mut txn)
				.state_get(&[self::ledger().pin_key(group(), rn(7), version)])
				.unwrap()
				.pop()
				.flatten()
				.is_some()
		});
		(seen, released, pins)
	};

	let shared = steps(true);
	assert_eq!(shared, steps(false));
	assert_eq!(shared.2, [false, false], "both pins must be gone once every pair is released");
}
