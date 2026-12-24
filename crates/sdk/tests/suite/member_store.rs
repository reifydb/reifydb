// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound, slice::from_ref};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_flow_async::{
	operator::host::TxnHostContext,
	timer::{extension::TimerExtension, wheel::TimerWheel},
	transaction::{FlowTransaction, operator_queue::TxnOperatorQueue, state::StateExtension},
};
use reifydb_flow_host::dispatcher::HostDispatcher;
use reifydb_flow_window::{state::forget_pass::IdentityForgetPass, timer::Timer};
use reifydb_model::{
	actors::pending::PendingWrite,
	common::{CommitVersion, OperatorClass},
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::{
			operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
			suffix_width_of,
		},
		state::{GroupStateKey, KeyspaceId, group::GroupId},
	},
	state::{
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{StateStore, TimerKind, TimerStore, member_timer_key, split_member_timer_key},
	},
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::flow::operator::{
	binding::context::PortContext,
	windowed::{guest_as_host::GuestAsHost, member_store::MemberStore},
};
use reifydb_testing::sdk::{
	binding::{Answered, Undeclared, in_process_context},
	in_process::transaction::TestFlowTransaction,
};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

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

fn empty_key() -> EncodedKey {
	EncodedKey::new(Vec::new())
}

fn stored(txn: &mut TestFlowTransaction, operator: OperatorId, key: &GroupStateKey) -> Option<EncodedPodRow> {
	TxnHostContext::new(txn, operator).state_get(from_ref(key)).unwrap().pop().flatten()
}

fn called_on_members<R>(
	txn: &mut TestFlowTransaction,
	run: impl FnOnce(&mut PortContext<'_, HostDispatcher<'_>>) -> R,
) -> Answered<R> {
	let mut host = TxnHostContext::new(txn, NODE).with_member_states(vec![STATE_A, STATE_B]);
	in_process_context::<Undeclared, _>(&mut host, NODE, OperatorClass::Windowed, run)
}

fn on_members<R>(txn: &mut TestFlowTransaction, run: impl FnOnce(&mut PortContext<'_, HostDispatcher<'_>>) -> R) -> R {
	called_on_members(txn, run).accepted()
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
fn two_member_stores_of_one_node_keep_separate_state_for_one_key() {
	// Fails when a member store writes under the node id or another member's id, so two windows share one row.
	let mut txn = transaction();
	let key = slot("window");

	let seen = on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0).state_set(vec![(key.clone(), EncodedPodRow::new(&[1]))]).unwrap();
		MemberStore::new(ctx, STATE_B, 1).state_set(vec![(key.clone(), EncodedPodRow::new(&[2]))]).unwrap();
		let a = MemberStore::new(ctx, STATE_A, 0).state_get(from_ref(&key)).unwrap();
		let b = MemberStore::new(ctx, STATE_B, 1).state_get(from_ref(&key)).unwrap();
		(a, b)
	});

	assert_eq!(seen.0, vec![Some(EncodedPodRow::new(&[1]))], "member A must read back its own row");
	assert_eq!(seen.1, vec![Some(EncodedPodRow::new(&[2]))], "member B must read back its own row");
	assert_eq!(stored(&mut txn, STATE_A, &key), Some(EncodedPodRow::new(&[1])), "A's row sits under A's id");
	assert_eq!(stored(&mut txn, STATE_B, &key), Some(EncodedPodRow::new(&[2])), "B's row sits under B's id");
	assert_eq!(stored(&mut txn, NODE, &key), None, "no member row may sit under the node id");
}

#[test]
fn member_stores_count_row_numbers_per_state_id() {
	// Fails when the counter is kept per node, so member B's row numbers start after member A's.
	let mut txn = transaction();

	let (first_a, first_b, second_a) = on_members(&mut txn, |ctx| {
		let first_a = MemberStore::new(ctx, STATE_A, 0).mint_row_numbers(3).unwrap();
		let first_b = MemberStore::new(ctx, STATE_B, 1).mint_row_numbers(1).unwrap();
		let second_a = MemberStore::new(ctx, STATE_A, 0).mint_row_numbers(1).unwrap();
		(first_a, first_b, second_a)
	});

	assert_eq!(first_b, first_a, "member B must start where a fresh operator starts, unmoved by member A");
	assert_eq!(second_a, RowNumber(first_a.0 + 3), "member A must continue its own counter");
}

#[test]
fn a_member_timer_is_armed_under_the_node_id_with_the_member_index_as_key() {
	// Fails when the timer is armed under the member state id, which no node owns, so it would never fire.
	let mut txn = transaction();
	let due = DateTime::from_millis(5_000);

	on_members(&mut txn, |ctx| MemberStore::new(ctx, STATE_B, 1).arm_timer(due, TimerKind::Tick, &empty_key()))
		.unwrap();

	let member_key = EncodedKey::new(vec![1u8]);
	assert_eq!(TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &member_key).unwrap(), Some(due));
	assert_eq!(TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &empty_key()).unwrap(), None);
	assert_eq!(TimerWheel::armed(STATE_B, &mut txn, TimerKind::Tick, &member_key).unwrap(), None);
	assert_eq!(TimerWheel::armed(STATE_B, &mut txn, TimerKind::Tick, &empty_key()).unwrap(), None);
}

#[test]
fn one_unique_kind_armed_by_two_members_is_two_timers() {
	// Fails when both members arm the same (kind, key), so the second arm moves the first member's timer.
	let mut txn = transaction();
	let early = DateTime::from_millis(5_000);
	let late = DateTime::from_millis(9_000);

	on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0).arm_timer(early, TimerKind::Tick, &empty_key()).unwrap();
		MemberStore::new(ctx, STATE_B, 1).arm_timer(late, TimerKind::Tick, &empty_key()).unwrap();
	});

	let armed_a = TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &EncodedKey::new(vec![0u8])).unwrap();
	let armed_b = TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &EncodedKey::new(vec![1u8])).unwrap();
	assert_eq!((armed_a, armed_b), (Some(early), Some(late)), "each member must hold its own timer");

	on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0).disarm_timer(early, TimerKind::Tick, &empty_key())
	})
	.unwrap();
	let armed_a = TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &EncodedKey::new(vec![0u8])).unwrap();
	let armed_b = TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &EncodedKey::new(vec![1u8])).unwrap();
	assert_eq!((armed_a, armed_b), (None, Some(late)), "disarming member A must leave member B armed");
}

#[test]
fn a_fired_member_timer_key_names_its_member_and_the_key_the_member_armed() {
	// Fails when the member byte is not the first byte, so the driver hands a timer to the wrong member.
	let inner = EncodedKey::new(vec![7u8, 8, 9]);

	assert_eq!(member_timer_key(1, &empty_key()).as_slice(), &[1u8]);
	assert_eq!(split_member_timer_key(member_timer_key(1, &empty_key()).as_slice()), Some((1, &[][..])));
	assert_eq!(split_member_timer_key(member_timer_key(3, &inner).as_slice()), Some((3, &[7u8, 8, 9][..])));
	assert_eq!(split_member_timer_key(&[]), None, "an empty key belongs to a single window, not to a member");
}

#[test]
fn a_member_store_call_leaves_the_context_on_the_node_id() {
	// Fails when the member target outlives the call, so the next plain write lands under the member id.
	let mut txn = transaction();
	let key = slot("window");

	on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0).state_set(vec![(key.clone(), EncodedPodRow::new(&[1]))]).unwrap();
		GuestAsHost(ctx).state_set(vec![(key.clone(), EncodedPodRow::new(&[9]))]).unwrap();
	});

	assert_eq!(stored(&mut txn, NODE, &key), Some(EncodedPodRow::new(&[9])), "the plain write is the node's");
	assert_eq!(stored(&mut txn, STATE_A, &key), Some(EncodedPodRow::new(&[1])), "member A keeps its own row");
}

#[test]
fn a_member_store_on_a_state_id_the_node_does_not_own_is_refused() {
	// Fails when an unknown state id is mapped to some other id instead of stopping the call.
	let mut txn = transaction();
	let key = slot("window");

	let call = called_on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, OUTSIDER, 2).state_set(vec![(key.clone(), EncodedPodRow::new(&[1]))])
	});

	let told = call.returned.expect_err("a state id outside the node must be refused").to_string();
	let kept = call.emitted.expect_err("a refused member must fail the whole call").to_string();
	for err in [told, kept] {
		assert!(err.contains("refused a state call for operator 99"), "got: {err}");
	}
	assert!(written(&txn).is_empty(), "a refused call must write nothing, under any id");
}

#[test]
fn a_single_window_store_writes_the_node_keys_and_the_empty_timer_key() {
	// Fails when the plain store path moves to another operator id or timer key, breaking stored single views.
	let key = slot("window");
	let due = DateTime::from_millis(5_000);

	let mut txn = transaction();
	on_members(&mut txn, |ctx| {
		GuestAsHost(ctx).state_set(vec![(key.clone(), EncodedPodRow::new(&[1]))]).unwrap();
		GuestAsHost(ctx).arm_timer(due, TimerKind::Tick, &empty_key()).unwrap();
	});

	let mut pinned = transaction();
	StateExtension::state_set(&mut pinned, NODE, vec![(key.clone(), EncodedPodRow::new(&[1]))]).unwrap();
	TimerExtension::arm_timer(
		&mut pinned,
		NODE,
		&Timer {
			due,
			kind: TimerKind::Tick,
			key: empty_key(),
		},
	)
	.unwrap();

	assert!(!written(&pinned).is_empty(), "the pinned writes must be visible to compare against");
	assert_eq!(written(&txn), written(&pinned), "a single window must write byte-identical keys and rows");
	assert_eq!(TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &empty_key()).unwrap(), Some(due));
}

#[test]
fn an_in_process_member_names_its_forgotten_groups_under_its_own_state_id() {
	// Fails when the forget leaves the guest under the node id, so the flush drops a group the member still holds.
	let mut txn = transaction();
	let doomed = GroupId::hashed(Hash128(7));
	let other = GroupId::hashed(Hash128(8));

	on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0).forget_at_flush(&[doomed]).unwrap();
		MemberStore::new(ctx, STATE_B, 1).forget_at_flush(&[other]).unwrap();
	});

	assert_eq!(txn.pending().forgets(), &[(STATE_A, doomed), (STATE_B, other)]);
	assert!(written(&txn).is_empty(), "a forget at flush is no state row, so the guest must write none");
}

#[test]
fn an_in_process_node_names_its_forgotten_groups_under_the_node_id_after_a_member_call() {
	// Fails when a member call leaves the host target on the member, so the node's forget names the member.
	let mut txn = transaction();
	let doomed = GroupId::hashed(Hash128(7));

	on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0).forget_at_flush(&[GroupId::hashed(Hash128(8))]).unwrap();
		GuestAsHost(ctx).forget_at_flush(&[doomed]).unwrap();
	});

	assert_eq!(txn.pending().forgets().last(), Some(&(NODE, doomed)));
}

fn seal_entry(byte: u8) -> OperatorQueueEntry {
	let width = OPERATOR_QUEUES
		[operator_queue_slot(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL).expect("the seal queue is a queue")]
	.width
	.expect("the seal queue has a fixed key width");
	(EncodedKey::new(vec![byte; width]), EncodedPodRow::new(&[byte]))
}

fn seal_head(txn: &mut TestFlowTransaction, operator: OperatorId) -> Option<OperatorQueueEntry> {
	TxnOperatorQueue {
		txn,
		operator,
	}
	.operator_queue_first(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded)
	.unwrap()
}

#[test]
fn an_in_process_member_pushes_its_queue_entries_under_its_own_state_id() {
	// Fails when the push leaves the guest on the node id, so the member's seal entry fires for the wrong window.
	let mut txn = transaction();
	on_members(&mut txn, |ctx| {
		MemberStore::new(ctx, STATE_A, 0)
			.operator_queue_push(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, vec![seal_entry(4)])
	})
	.unwrap();
	assert_eq!(seal_head(&mut txn, STATE_A), Some(seal_entry(4)));
	assert_eq!(seal_head(&mut txn, NODE), None);
	assert_eq!(seal_head(&mut txn, STATE_B), None);
}

#[test]
fn an_in_process_guest_pops_what_it_pushed_through_the_host_copy() {
	// Fails when the guest path reads the shared store instead of the txn copy, so its own pushes are invisible.
	let mut txn = transaction();
	let (popped, left) = on_members(&mut txn, |ctx| {
		let mut guest = GuestAsHost(ctx);
		guest.operator_queue_push(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, vec![seal_entry(7), seal_entry(2)])
			.unwrap();
		let popped = guest
			.operator_queue_pop(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded, &[0xFF; 8], 10)
			.unwrap();
		let left = guest
			.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded, 10)
			.unwrap();
		(popped, left)
	});
	assert_eq!(popped, vec![seal_entry(2), seal_entry(7)]);
	assert!(left.is_empty(), "a popped entry must leave the copy");
	assert_eq!(seal_head(&mut txn, NODE), None);
}
