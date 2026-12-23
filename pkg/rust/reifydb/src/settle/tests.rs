// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::common::CommitVersion;
use reifydb_runtime::fatal::FatalConfig;
use reifydb_value::params::Params;

use super::{SettleGuard, SettleState};
use crate::{Database, EmbeddedRuntimeConfig, embedded};

fn db() -> Database {
	embedded::memory()
		.with_runtime_config(EmbeddedRuntimeConfig::default().seeded(7).fatal(FatalConfig::disarmed()))
		.build()
		.expect("dst database builds")
}

fn with_table() -> Database {
	let db = db();
	db.admin_as_root("CREATE NAMESPACE app", Params::None).expect("create namespace");
	db.admin_as_root("CREATE TABLE app::t { id: int32, val: int32 }", Params::None).expect("create table");
	db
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
fn a_nested_settle_is_refused_rather_than_corrupting_an_actor() {
	// Re-entering the driver would let run_until_idle step a cell that is already mid
	// process_one, which panics on the state borrow and is then swallowed by catch_unwind
	// into a silently dead actor. The guard has to turn that into an error the caller sees.
	let db = with_table();
	let outer = SettleGuard::enter().expect("first entry");
	let nested = db.settle_ephemeral_subscriptions();
	assert!(nested.is_err(), "a nested settle must be refused");
	assert!(nested.unwrap_err().to_string().contains("re-entered"), "the refusal must say why it was refused");
	drop(outer);

	db.settle_ephemeral_subscriptions().expect("settling works again once the outer guard is gone");
}
