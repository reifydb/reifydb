// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_async::{operator::host::TxnHostContext, transaction::FlowTransaction};
use reifydb_model::{
	common::CommitVersion,
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
	},
	state::timer::{StateStore, TimerKind},
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_testing::sdk::in_process::transaction::TestFlowTransaction;
use reifydb_value::value::datetime::DateTime;

use super::{InProcessContext, OperatorId};
use crate::flow::operator::context::{GuestContext, GuestEmitContext, GuestState, Windowed};

const NODE: OperatorId = OperatorId(1);

fn key(name: &str) -> EncodedKey {
	EncodedKey::new(name.as_bytes())
}

#[test]
fn a_dylib_read_of_an_absent_group_writes_nothing() {
	let mut txn = TestFlowTransaction::new(CommitVersion(7), Clock::Mock(MockClock::new(0)));
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	let mut host = TxnHostContext::new(&mut txn, NODE);
	let group = GroupId::of(&key("absent"));
	let absent = OperatorStateKey::inner_encoded(group, KeyspaceId::ACCUMULATOR, []);

	assert!(host.state_get(from_ref(&absent)).unwrap().pop().flatten().is_none());

	assert!(
		host.group_sweep(&[group], usize::MAX, KeyspaceMask::all()).unwrap().rows.is_empty(),
		"the probe must leave no row"
	);
}

fn stored_key(id: &str) -> GroupStateKey {
	let width =
		suffix_width_of(KeyspaceId::GUEST_ACCUMULATOR).expect("the guest accumulator keyspace is catalogued");
	let mut slot = id.as_bytes().to_vec();
	slot.resize(width, 0);
	GroupStateKey::new(GroupId::ROOT, KeyspaceId::GUEST_ACCUMULATOR, slot)
}

#[test]
fn a_dylib_batch_read_hands_back_the_key_the_guest_wrote() {
	let mut txn = TestFlowTransaction::new(CommitVersion(7), Clock::Mock(MockClock::new(0)));
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	let mut host = TxnHostContext::new(&mut txn, NODE);

	let written = stored_key("entry");
	host.state_set(vec![(written.clone(), EncodedPodRow::new(&[7]))]).unwrap();

	assert_eq!(
		host.state_get(from_ref(&written)).unwrap(),
		vec![Some(EncodedPodRow::new(&[7]))],
		"state_get must answer the key that was written"
	);

	let from_range: Vec<GroupStateKey> = host
		.group_sweep(&[GroupId::ROOT], usize::MAX, KeyspaceMask::all())
		.unwrap()
		.rows
		.into_iter()
		.map(|(key, _)| key)
		.collect();
	assert_eq!(from_range, vec![written.clone()], "a group sweep must return the key that was written");

	let mut visited = Vec::new();
	let mut guest = InProcessContext::new(&mut host, NODE, &[]);
	GuestContext::<Windowed>::window_state(&mut guest)
		.get_bytes(from_ref(&written), &mut |key, _| {
			visited.push(key);
			Ok(())
		})
		.unwrap();
	assert_eq!(visited, vec![written], "a guest batch read must visit the key that was written");
}

#[test]
fn an_in_process_guest_cannot_arm_or_disarm_the_forget_pass_timer() {
	let mut txn = TestFlowTransaction::new(CommitVersion(7), Clock::Mock(MockClock::new(0)));
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	let mut host = TxnHostContext::new(&mut txn, NODE);
	let mut ctx = InProcessContext::new(&mut host, NODE, &[]);
	let due = DateTime::from_millis(5_000);

	let armed = ctx.arm_timer(due, TimerKind::ForgetPass, &key("r")).expect_err("arming ForgetPass must fail");
	let disarmed =
		ctx.disarm_timer(due, TimerKind::ForgetPass, &key("r")).expect_err("disarming ForgetPass must fail");

	assert!(armed.to_string().contains("FLOW_074"), "expected FLOW_074, got: {armed}");
	assert!(disarmed.to_string().contains("FLOW_074"), "expected FLOW_074, got: {disarmed}");
	ctx.arm_timer(due, TimerKind::Seal, &key("s")).expect("a guest Seal timer must still arm");
	ctx.disarm_timer(due, TimerKind::Seal, &key("s")).expect("and still disarm");
}

#[test]
fn an_in_process_guest_arms_a_tick_one_at_a_time_and_never_in_a_batch() {
	let mut txn = TestFlowTransaction::new(CommitVersion(7), Clock::Mock(MockClock::new(0)));
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	let mut host = TxnHostContext::new(&mut txn, NODE);
	let mut ctx = InProcessContext::new(&mut host, NODE, &[]);
	let due = DateTime::from_millis(5_000);

	ctx.arm_timer(due, TimerKind::Tick, &key("t")).expect("a guest Tick must arm");
	ctx.disarm_timer(due, TimerKind::Tick, &key("t")).expect("and disarm");
	let rearmed = ctx.rearm_timers(TimerKind::Tick, &[]).expect_err("a batched Tick rearm must fail");

	assert!(rearmed.to_string().contains("FLOW_097"), "expected FLOW_097, got: {rearmed}");
	ctx.rearm_timers(TimerKind::Seal, &[]).expect("a batched Seal rearm must still pass");
}
