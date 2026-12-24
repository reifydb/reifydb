// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::flow::FlowId;

use super::*;

fn parts() -> (ReaderPosition, FlowPositionTracker, FlowMaterialization) {
	let poll = ReaderPosition::new();
	let flows = FlowPositionTracker::new();
	let materialization = FlowMaterialization::new(poll.clone(), flows.clone());
	(poll, flows, materialization)
}

#[test]
fn with_no_live_flows_the_polled_through_is_the_caught_up_position() {
	let (poll, _flows, materialization) = parts();
	poll.store(CommitVersion(7));

	assert_eq!(materialization.caught_up(), CommitVersion(7));
}

#[test]
fn the_slowest_flow_bounds_the_caught_up_position() {
	let (poll, flows, materialization) = parts();
	poll.store(CommitVersion(20));
	flows.update(FlowId(1), CommitVersion(12));
	flows.update(FlowId(2), CommitVersion(5));

	assert_eq!(
		materialization.caught_up(),
		CommitVersion(5),
		"the caught-up position followed discovery or the fastest flow instead of the slowest one"
	);
}

#[test]
fn a_cursor_past_the_input_does_not_count_while_flow_output_is_unconsumed() {
	let (poll, flows, materialization) = parts();
	poll.store(CommitVersion(14));
	flows.update(FlowId(1), CommitVersion(9));
	flows.update(FlowId(2), CommitVersion(9));
	materialization.record_output(CommitVersion(14));

	assert_eq!(
		materialization.caught_up(),
		CommitVersion(0),
		"unconsumed flow output did not hold the caught-up position back, so a chained view reads stale"
	);
}

#[test]
fn the_caught_up_position_advances_once_every_flow_passes_the_materialized_through() {
	let (poll, flows, materialization) = parts();
	poll.store(CommitVersion(14));
	flows.update(FlowId(1), CommitVersion(9));
	flows.update(FlowId(2), CommitVersion(9));
	materialization.record_output(CommitVersion(14));
	assert_eq!(materialization.caught_up(), CommitVersion(0));

	flows.update(FlowId(1), CommitVersion(14));
	flows.update(FlowId(2), CommitVersion(14));

	assert_eq!(materialization.caught_up(), CommitVersion(14));
}

#[test]
fn the_caught_up_position_never_regresses_when_new_output_lands() {
	let (poll, flows, materialization) = parts();
	poll.store(CommitVersion(14));
	flows.update(FlowId(1), CommitVersion(14));
	materialization.record_output(CommitVersion(14));
	assert_eq!(materialization.caught_up(), CommitVersion(14));

	poll.store(CommitVersion(20));
	materialization.record_output(CommitVersion(20));

	assert_eq!(
		materialization.caught_up(),
		CommitVersion(14),
		"the caught-up position moved backwards while a fresh commit was in flight"
	);
}
