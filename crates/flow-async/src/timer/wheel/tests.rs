// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{keyspace::timer::TimerWheelKey, state::KeyspaceId},
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::{factory::time::at_millis, value::datetime::DateTime};

use crate::{
	timer::wheel::TimerWheel,
	transaction::{
		FlowTransaction, deferred::DeferredTransaction, operator_queue::OperatorQueueExtension,
		substrate::tests::persist, tests::FlowTxn,
	},
};

const OPERATOR: OperatorId = OperatorId(1);

fn forget_pass(millis: i64) -> Timer {
	Timer {
		due: at_millis(millis),
		kind: TimerKind::ForgetPass,
		key: EncodedKey::new(Vec::new()),
	}
}

fn seal(millis: i64, key: &str) -> Timer {
	Timer {
		due: at_millis(millis),
		kind: TimerKind::Seal,
		key: EncodedKey::new(key.as_bytes()),
	}
}

fn wheel_entries(txn: &mut DeferredTransaction) -> Vec<(DateTime, TimerKind)> {
	txn.operator_queue_peek(OPERATOR, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, Bound::Unbounded, usize::MAX)
		.into_iter()
		.map(|(key, _)| {
			let wheel = TimerWheelKey::from_suffix_bytes(key.as_slice()).expect("a wheel key decodes");
			(wheel.due.0, wheel.kind.0)
		})
		.collect()
}

fn commit(engine: &TestEngine, mut txn: DeferredTransaction) {
	persist(&engine.inner().operator_state(), &txn.take_pending());
}

#[test]
fn arming_a_unique_timer_twice_moves_its_one_wheel_entry_and_the_map_follows() {
	// Without the remove of the old entry the wheel keeps a stale forget pass that fires with nothing armed.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();

	TimerWheel::arm(OPERATOR, &mut txn, &forget_pass(5_000)).unwrap();
	TimerWheel::arm(OPERATOR, &mut txn, &forget_pass(7_000)).unwrap();

	assert_eq!(wheel_entries(&mut txn), vec![(at_millis(7_000), TimerKind::ForgetPass)]);
	assert_eq!(
		TimerWheel::armed(OPERATOR, &mut txn, TimerKind::ForgetPass, &forget_pass(0).key).unwrap(),
		Some(at_millis(7_000)),
		"the unique map must name the instant the wheel now holds"
	);
}

#[test]
fn a_re_arm_moved_in_a_later_txn_moves_the_committed_entry() {
	// Reading the unique map from the shared store instead of the copy would leave the committed entry behind.
	let engine = TestEngine::new();
	let mut first = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut first, &forget_pass(5_000)).unwrap();
	commit(&engine, first);

	let mut txn = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut txn, &forget_pass(3_000)).unwrap();

	assert_eq!(wheel_entries(&mut txn), vec![(at_millis(3_000), TimerKind::ForgetPass)]);
	assert_eq!(
		TimerWheel::armed(OPERATOR, &mut txn, TimerKind::ForgetPass, &forget_pass(0).key).unwrap(),
		Some(at_millis(3_000))
	);
}

#[test]
fn disarm_by_key_removes_the_wheel_entry_and_the_map_entry() {
	// A disarm that leaves either half behind fires a cancelled forget pass or blocks the next arm.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut txn, &forget_pass(5_000)).unwrap();

	TimerWheel::disarm_by_key(OPERATOR, &mut txn, TimerKind::ForgetPass, &forget_pass(0).key).unwrap();

	assert!(wheel_entries(&mut txn).is_empty(), "the wheel entry must go");
	assert_eq!(TimerWheel::armed(OPERATOR, &mut txn, TimerKind::ForgetPass, &forget_pass(0).key).unwrap(), None);
}

#[test]
fn a_dropped_txn_leaves_the_wheel_and_the_unique_map_as_committed() {
	// An arm that leaked out of a dropped txn would fire a timer whose state change never committed.
	let engine = TestEngine::new();
	let mut first = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut first, &forget_pass(5_000)).unwrap();
	commit(&engine, first);

	let mut dropped = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut dropped, &forget_pass(9_000)).unwrap();
	TimerWheel::arm(OPERATOR, &mut dropped, &seal(1_000, "a")).unwrap();
	drop(dropped);

	let mut txn = engine.flow_txn().deferred();
	assert_eq!(wheel_entries(&mut txn), vec![(at_millis(5_000), TimerKind::ForgetPass)]);
	assert_eq!(
		TimerWheel::armed(OPERATOR, &mut txn, TimerKind::ForgetPass, &forget_pass(0).key).unwrap(),
		Some(at_millis(5_000))
	);
}

#[test]
fn pop_due_takes_due_timers_in_key_order_up_to_the_limit_and_leaves_the_rest() {
	// Popping past the watermark fires early; ignoring the limit breaks the per dispatch budget.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	for timer in [seal(6_000, "c"), seal(5_000, "b"), seal(5_000, "a"), seal(9_000, "late")] {
		TimerWheel::arm(OPERATOR, &mut txn, &timer).unwrap();
	}

	let first = TimerWheel::pop_due(OPERATOR, &mut txn, at_millis(8_000), 2).unwrap();
	let second = TimerWheel::pop_due(OPERATOR, &mut txn, at_millis(8_000), 10).unwrap();

	assert_eq!(first.len(), 2, "the limit caps one pop");
	assert!(first.iter().all(|timer| timer.due == at_millis(5_000)), "the earliest due pops first");
	assert_eq!(second, vec![seal(6_000, "c")], "the next pop goes on from the head and stops at the watermark");
	assert_eq!(TimerWheel::earliest(OPERATOR, &mut txn).unwrap(), Some(at_millis(9_000)));
}

#[test]
fn popping_a_unique_timer_clears_its_map_entry() {
	// A map entry left after the pop turns the next arm at that instant into a no-op, so the timer is lost.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut txn, &forget_pass(5_000)).unwrap();

	let popped = TimerWheel::pop_due(OPERATOR, &mut txn, at_millis(5_000), 10).unwrap();

	assert_eq!(popped, vec![forget_pass(5_000)]);
	assert_eq!(TimerWheel::armed(OPERATOR, &mut txn, TimerKind::ForgetPass, &forget_pass(0).key).unwrap(), None);
	assert_eq!(TimerWheel::earliest(OPERATOR, &mut txn).unwrap(), None);
}
