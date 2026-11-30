// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

const STALL_MS: i64 = 1_000;

fn at(millis: i64) -> DateTime {
	DateTime::from_millis(millis)
}

fn watch() -> StallWatch {
	StallWatch::new(FlowId(1), CommitVersion(0), Duration::from_milliseconds(STALL_MS).unwrap())
}

#[test]
fn a_cursor_that_never_advances_while_input_is_available_is_reported_stalled() {
	let health = FlowHealthRegistry::new();
	let mut watch = watch();

	assert_eq!(watch.observe(&health, CommitVersion(0), CommitVersion(5), at(0)), None);
	assert_eq!(
		health.stalled_count(),
		0,
		"the first observation only starts the clock, or every transient pause reports a stall"
	);

	let stall = watch.observe(&health, CommitVersion(0), CommitVersion(5), at(STALL_MS + 1));

	assert_eq!(
		stall,
		Some(Stall {
			cursor: CommitVersion(0),
			pending: 5,
		}),
		"the report must name where the flow is pinned and how much input waits behind it"
	);
	assert_eq!(
		health.stalled(),
		vec![FlowId(1)],
		"a cursor pinned below the safe bound past the timeout must reach the registry, or the stall \
		 stays invisible"
	);
	assert_eq!(health.stalls(), 1, "the stall must count once so a recovered stall is still evidence");
}

#[test]
fn a_cursor_that_advances_restarts_the_stall_clock() {
	let health = FlowHealthRegistry::new();
	let mut watch = watch();
	let safe = CommitVersion(5);

	watch.observe(&health, CommitVersion(0), safe, at(0));
	watch.observe(&health, CommitVersion(1), safe, at(STALL_MS - 1));

	watch.observe(&health, CommitVersion(1), safe, at(STALL_MS + 1));
	assert_eq!(
		health.stalled_count(),
		0,
		"progress must restart the window, otherwise a slow but living flow is reported dead"
	);

	watch.observe(&health, CommitVersion(1), safe, at(2 * STALL_MS + 2));
	assert_eq!(
		health.stalled_count(),
		1,
		"the restarted window must still elapse, or one advance buys permanent immunity"
	);
}

#[test]
fn a_flow_that_recovers_clears_its_stall() {
	let health = FlowHealthRegistry::new();
	let mut watch = watch();
	let safe = CommitVersion(5);

	watch.observe(&health, CommitVersion(0), safe, at(0));
	watch.observe(&health, CommitVersion(0), safe, at(STALL_MS + 1));
	assert_eq!(health.stalled_count(), 1, "precondition: the flow must be reported stalled");

	watch.observe(&health, CommitVersion(1), safe, at(STALL_MS + 2));

	assert_eq!(health.stalled_count(), 0, "a flow that moves again must leave the registry");
	assert_eq!(health.stalls(), 1, "clearing must not erase the record that it happened");
}

#[test]
fn a_caught_up_flow_is_never_reported_stalled() {
	let health = FlowHealthRegistry::new();
	let mut watch = watch();
	let caught_up = CommitVersion(5);

	watch.observe(&health, caught_up, caught_up, at(0));
	watch.observe(&health, caught_up, caught_up, at(10 * STALL_MS));

	assert_eq!(
		health.stalled_count(),
		0,
		"an idle flow with nothing to read is not stalled, and reporting it would bury the real ones"
	);
}
