// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice::from_ref};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_flow_async::{
	operator::host::{HostContext, TxnHostContext},
	timer::wheel::TimerWheel,
	transaction::FlowTransaction,
};
use reifydb_model::{
	actors::pending::PendingWrite,
	common::CommitVersion,
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, group::GroupId},
	},
	state::timer::{StateStore, TimerKind, TimerStore},
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_testing::sdk::in_process::transaction::TestFlowTransaction;
use reifydb_value::value::datetime::DateTime;

const NODE: OperatorId = OperatorId(1);
const STATE_A: OperatorId = OperatorId(11);
const STATE_B: OperatorId = OperatorId(12);
const OUTSIDER: OperatorId = OperatorId(99);

fn transaction() -> TestFlowTransaction {
	let mut txn = TestFlowTransaction::new(CommitVersion(7), Clock::Mock(MockClock::new(0)));
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	txn
}

fn slot(id: &str) -> GroupStateKey {
	let width =
		suffix_width_of(KeyspaceId::GUEST_ACCUMULATOR).expect("the guest accumulator keyspace is catalogued");
	let mut slot = id.as_bytes().to_vec();
	slot.resize(width, 0);
	GroupStateKey::new(GroupId::ROOT, KeyspaceId::GUEST_ACCUMULATOR, slot)
}

fn row(value: u8) -> EncodedPodRow {
	EncodedPodRow::new(&[value])
}

fn members(txn: &mut TestFlowTransaction) -> TxnHostContext<'_, TestFlowTransaction> {
	TxnHostContext::new(txn, NODE).with_member_states(vec![STATE_A, STATE_B])
}

fn stored(txn: &mut TestFlowTransaction, operator: OperatorId, key: &GroupStateKey) -> Option<EncodedPodRow> {
	TxnHostContext::new(txn, operator).state_get(from_ref(key)).unwrap().pop().flatten()
}

fn written(txn: &TestFlowTransaction) -> HashMap<EncodedKey, EncodedBytes> {
	txn.pending()
		.iter_sorted()
		.filter_map(|(key, write)| match write {
			PendingWrite::Set(bytes) => Some((key.clone(), bytes.clone())),
			PendingWrite::Remove {
				..
			} => None,
		})
		.collect()
}

#[test]
fn a_state_call_naming_the_node_id_writes_what_a_host_without_members_writes() {
	// Fails when naming the node id changes a key, which would orphan the state of every guest built today.
	let key = slot("window");
	let due = DateTime::from_millis(5_000);
	let empty = EncodedKey::new(Vec::new());

	let mut txn = transaction();
	let mut host = members(&mut txn);
	host.state_target(NODE).expect("the node id is always allowed");
	host.state_set(vec![(key.clone(), row(1))]).unwrap();
	host.arm_timer(due, TimerKind::Tick, &empty).unwrap();
	let first = host.mint_row_numbers(2).unwrap();

	let mut plain_txn = transaction();
	let mut plain = TxnHostContext::new(&mut plain_txn, NODE);
	plain.state_set(vec![(key.clone(), row(1))]).unwrap();
	plain.arm_timer(due, TimerKind::Tick, &empty).unwrap();
	let plain_first = plain.mint_row_numbers(2).unwrap();

	assert_eq!(first, plain_first, "the node's row numbers must start where they start today");
	assert!(!written(&plain_txn).is_empty(), "the plain host's writes must be visible to compare against");
	assert_eq!(written(&txn), written(&plain_txn), "naming the node id must write byte-identical keys");
}

#[test]
fn a_state_call_naming_a_member_reads_and_writes_under_that_member_only() {
	// Fails when the host ignores the named id, so every member's state lands in one row under the node.
	let mut txn = transaction();
	let key = slot("window");

	let mut host = members(&mut txn);
	host.state_target(STATE_A).unwrap();
	host.state_set(vec![(key.clone(), row(1))]).unwrap();
	assert_eq!(host.state_get(from_ref(&key)).unwrap(), vec![Some(row(1))], "member A reads its own row");
	host.state_target(STATE_B).unwrap();
	assert_eq!(host.state_get(from_ref(&key)).unwrap(), vec![None], "member B must not see member A's row");
	host.state_target(NODE).unwrap();
	assert_eq!(host.state_get(from_ref(&key)).unwrap(), vec![None], "the node must not see member A's row");

	assert_eq!(stored(&mut txn, STATE_A, &key), Some(row(1)), "the row sits under member A's id");
	assert_eq!(stored(&mut txn, STATE_B, &key), None);
	assert_eq!(stored(&mut txn, NODE, &key), None);
}

#[test]
fn a_state_call_naming_an_id_outside_the_node_is_refused() {
	// Fails when an unknown id is accepted or mapped to the node, letting one operator write another's state.
	let mut txn = transaction();
	let key = slot("window");

	let mut host = members(&mut txn);
	host.state_target(STATE_A).unwrap();
	let err = host.state_target(OUTSIDER).expect_err("an id outside the node must be refused");
	let message = err.to_string();
	assert!(message.contains("operator 1 refused a state call for operator 99"), "got: {message}");

	host.state_set(vec![(key.clone(), row(1))]).unwrap();
	assert_eq!(stored(&mut txn, STATE_A, &key), Some(row(1)), "a refusal must leave the earlier target in place");
	assert_eq!(stored(&mut txn, OUTSIDER, &key), None, "nothing may be written under the refused id");

	let mut single = TxnHostContext::new(&mut txn, NODE);
	single.state_target(STATE_A).expect_err("a node without members must refuse every id but its own");
}

#[test]
fn a_timer_call_while_a_member_is_named_is_refused() {
	// Fails when a timer is armed under a member state id, where no node exists and it would be skipped silently.
	let mut txn = transaction();
	let due = DateTime::from_millis(5_000);
	let member_key = EncodedKey::new(vec![1u8]);

	let mut host = members(&mut txn);
	host.state_target(STATE_B).unwrap();
	let err = host.arm_timer(due, TimerKind::Tick, &member_key).expect_err("a member id holds no timers");
	assert!(err.to_string().contains("refused a timer call for member state 12"), "got: {err}");
	host.disarm_timer(due, TimerKind::Tick, &member_key).expect_err("disarm must be refused the same way");

	host.state_target(NODE).unwrap();
	host.arm_timer(due, TimerKind::Tick, &member_key).unwrap();
	assert_eq!(TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &member_key).unwrap(), Some(due));
	assert_eq!(TimerWheel::armed(STATE_B, &mut txn, TimerKind::Tick, &member_key).unwrap(), None);
}
