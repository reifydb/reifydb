// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{id::subscription::SubscriptionId, subscription::HydrationConfig},
};
use reifydb_runtime::{RuntimeConfig, fatal::FatalConfig};
use reifydb_value::{params::Params, value::frame::frame::Frame};

use super::{SettleBudget, SettleGuard, SettleState};
use crate::{Database, WithSubsystem, embedded, subscribe::Subscription};

fn db() -> Database {
	embedded::memory()
		.with_runtime_config(RuntimeConfig::default().seeded(7).fatal(FatalConfig::disarmed()))
		.build()
		.expect("dst database builds")
}

fn with_table() -> Database {
	let db = db();
	db.admin_as_root("CREATE NAMESPACE app", Params::None).expect("create namespace");
	db.admin_as_root("CREATE TABLE app::t { id: int32, val: int32 }", Params::None).expect("create table");
	db
}

fn subscribe(db: &Database) -> Subscription {
	let sub = db
		.subscribe_as_root("FROM app::t MAP { id, val }", Params::None, HydrationConfig::default())
		.expect("subscribe");
	db.settle_subscriptions().expect("settle after subscribe");
	sub.drain(usize::MAX);
	sub
}

fn insert(db: &Database, id: i32, val: i32) {
	db.command_as_root(&format!("INSERT app::t [{{id: {id}, val: {val}}}]"), Params::None).expect("insert");
}

fn row_count(sub: &Subscription) -> usize {
	let frames: Vec<Frame> = sub.drain(usize::MAX);
	frames.iter().map(|f| f.row_count()).sum()
}

/// A state in which every one of the four signals is satisfied.
fn quiescent_state() -> SettleState {
	SettleState {
		actors_pending: false,
		target: CommitVersion(10),
		flow_caught_up: Some(CommitVersion(10)),
		released: CommitVersion(10),
		subscription: CommitVersion(10),
		pending_batches: 3,
	}
}

#[test]
fn settle_delivers_a_write_to_a_table_subscription() {
	// The whole point of the driver: under dst the calling thread is the executor, so
	// without it nothing steps the actor system and an inserted row never reaches the
	// subscriber's queue at all.
	let db = with_table();
	let sub = subscribe(&db);

	insert(&db, 1, 10);
	let settled = db.settle_subscriptions().expect("settle after insert");

	assert_eq!(row_count(&sub), 1, "the inserted row must be staged for the subscriber");
	assert!(settled.is_complete(), "no subscription may have overrun: {:?}", settled.lagged);
}

#[test]
fn settle_delivers_every_write_in_a_sequence() {
	// Repeated settling has to keep working, not just the first one: each write must be
	// picked up on the settle that follows it, and none may be left behind for the next.
	let db = with_table();
	let sub = subscribe(&db);

	for id in 1..=3 {
		insert(&db, id, id * 10);
		db.settle_subscriptions().expect("settle after insert");
		assert_eq!(row_count(&sub), 1, "write {id} must be delivered by the settle that follows it");
	}
}

#[test]
fn a_settled_pipeline_stays_settled_for_one_confirming_pass() {
	// Quiescence is "the last pass produced nothing", so one confirming pass is the minimum and
	// also the ceiling once the pipeline is quiet. More than that would mean the predicate
	// keeps seeing work that is not there, and every caller would pay for it on every call.
	let db = with_table();
	let sub = subscribe(&db);
	insert(&db, 1, 10);

	let first = db.settle_subscriptions().expect("first settle");
	let second = db.settle_subscriptions().expect("second settle");
	assert_eq!(first.passes, 1, "delivering one write must not need more than the confirming pass");
	assert_eq!(second.passes, 1, "settling an already quiescent pipeline must not spin");
	assert_eq!(row_count(&sub), 1, "the row is still there; settling must not consume it");
}

#[test]
fn exhausting_the_budget_reports_what_was_pending() {
	// A genuine pipeline bug must surface as a diagnosis, not a hang. The same state that a
	// one-pass budget settles must fail under a zero-pass budget, which is what makes this a
	// test of the bound rather than of an unsettleable pipeline.
	let db = with_table();
	let sub = subscribe(&db);
	insert(&db, 1, 10);

	let err = db
		.settle_subscriptions_within(SettleBudget::Passes(0))
		.expect_err("a zero-pass budget cannot confirm quiescence");
	let message = err.to_string();
	assert!(message.contains("did not reach quiescence within 0 passes"), "unexpected message: {message}");
	for signal in [
		"actors_pending=",
		"tx_target=",
		"flow_caught_up=",
		"released=",
		"subscription=",
		"pending_batches=",
		"staged_batches_before_last_pass=",
	] {
		assert!(message.contains(signal), "message must name {signal}, got: {message}");
	}

	db.settle_subscriptions_within(SettleBudget::Passes(1)).expect("one pass is enough for this state");
	assert_eq!(row_count(&sub), 1, "the write is still delivered once the budget allows a pass");
}

#[test]
fn quiescence_needs_all_four_signals() {
	// The four signals answer different questions and none of them subsumes another. A
	// caught-up commit log consumer says nothing about whether a deferred flow materialized its
	// output, and an idle ready queue says nothing about work still parked on a timer. Drop
	// any one clause and this fails.
	let previous = Some(quiescent_state().pending_batches);
	assert!(quiescent_state().is_quiescent(previous), "the all-signals-satisfied state must be quiescent");

	let mut actors = quiescent_state();
	actors.actors_pending = true;
	assert!(!actors.is_quiescent(previous), "messages in the ready queue are outstanding work");

	let mut flow = quiescent_state();
	flow.flow_caught_up = Some(CommitVersion(9));
	assert!(!flow.is_quiescent(previous), "flow output short of the commit target is not materialized yet");

	let mut consumer = quiescent_state();
	consumer.subscription = CommitVersion(9);
	assert!(!consumer.is_quiescent(previous), "a commit log consumer behind its producer still has work");

	let mut staged = quiescent_state();
	staged.pending_batches += 1;
	assert!(!staged.is_quiescent(previous), "a batch staged during the last pass means work was produced");

	assert!(!quiescent_state().is_quiescent(None), "nothing can be concluded before the first pass");
}

#[test]
fn an_absent_flow_caught_up_is_not_treated_as_a_lagging_one() {
	// Without a flow subsystem nobody publishes the caught-up position. Reading that
	// absence as version zero would make the loop wait forever for output that no one is
	// producing.
	let mut state = quiescent_state();
	state.flow_caught_up = None;
	assert!(state.is_quiescent(Some(state.pending_batches)));
}

#[test]
fn a_nested_settle_is_refused_rather_than_corrupting_an_actor() {
	// Re-entering the driver would let run_until_idle step a cell that is already mid
	// process_one, which panics on the state borrow and is then swallowed by catch_unwind
	// into a silently dead actor. The guard has to turn that into an error the caller sees.
	let db = with_table();
	let outer = SettleGuard::enter().expect("first entry");
	let nested = db.settle_subscriptions();
	assert!(nested.is_err(), "a nested settle must be refused");
	assert!(nested.unwrap_err().to_string().contains("re-entered"), "the refusal must say why it was refused");
	drop(outer);

	db.settle_subscriptions().expect("settling works again once the outer guard is gone");
}

#[test]
fn stopping_settles_before_it_flushes() {
	// stop() drains the commit log consumers and then flushes the stores. Under dst that drain is
	// the only thing between a write and shutdown that can step an actor, so if it does not
	// settle, the write is simply lost at exit. No explicit settle here on purpose.
	let mut db = with_table();
	let sub = subscribe(&db);
	insert(&db, 1, 10);

	db.stop().expect("stop");
	assert_eq!(row_count(&sub), 1, "shutdown must drive the write to the subscriber, not drop it");
}

#[test]
fn a_healthy_subscription_is_not_reported_as_lagged() {
	// Lag and quiescence are deliberately separate: an overrun subscription surrendered its
	// queue and therefore settles like any other, so `lagged` is the only thing that can tell
	// a caller whether delivery was actually complete.
	let db = with_table();
	let sub = subscribe(&db);
	insert(&db, 1, 10);

	let settled = db.settle_subscriptions().expect("settle");
	assert_eq!(settled.lagged, Vec::<SubscriptionId>::new(), "a subscriber that kept up is not lagged");
	assert!(settled.is_complete());
	assert_eq!(row_count(&sub), 1);
}

/// Starting the flow subsystem publishes its operator catalog and then waits on the event bus
/// to drain. That wait used to block the calling thread, which under dst is the only thread
/// that can run the bus actor, so the reply it waited for could never be sent and `build`
/// hung forever. Nothing else here can catch that: every other test in this module builds
/// without a flow subsystem, and a hang is not a failure any assertion can observe.
#[test]
fn database_with_flow_subsystem_builds_under_dst() {
	let db = embedded::memory()
		.with_runtime_config(RuntimeConfig::default().seeded(7).fatal(FatalConfig::disarmed()))
		.with_flow(|flow| flow)
		.build()
		.expect("dst database with a flow subsystem builds");

	// Reaching a working database, not merely returning from build, is the point.
	db.admin_as_root("CREATE NAMESPACE app", Params::None).expect("create namespace");
}
