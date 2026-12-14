// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	interface::catalog::flow::OperatorId,
};
use reifydb_sdk::flow::operator::windowed::{carry::CarryDriver, plain::PlainDriver};
use reifydb_testing_sdk::builders::TestChangeBuilder;
use reifydb_value::{factory::time::millis, value::diff_type::DiffType};

use crate::sdk::{
	members::{
		Probe, REFUSED_SIZE, SIZES, STATES, carry::CarryProbe, group_with, input_fields, input_row,
		members_with, mounted, probe, probe_log, rows_of, state_keys_of, tumbling, window_order,
	},
	output_layout,
};

const OPEN: u64 = 86_400_000;

fn row(kind: DiffType, at_ms: u64, volume: f64) -> (DiffType, String, u64, f64) {
	(kind, "BTC".to_string(), window_order(at_ms), volume)
}

#[test]
fn each_member_of_a_group_emits_its_rows_to_its_own_target_only() {
	// Fails when every member emits to target 0: members 1 and 2 come back empty.
	let mut group = probe(1, group_with(OPEN));
	let layout = output_layout(&group);
	let input = TestChangeBuilder::new()
		.insert(input_row(1, "BTC", 0, 10.0))
		.insert(input_row(2, "BTC", 1_500, 5.0))
		.insert(input_row(3, "BTC", 90_000, 1.0))
		.build();

	let out = group.apply_members(input).expect("a member node emits per member");

	assert_eq!(out.len(), 3);
	assert_eq!(
		rows_of(&layout, &out[0]),
		[row(DiffType::Insert, 0, 10.0), row(DiffType::Insert, 1_000, 5.0), row(DiffType::Insert, 90_000, 1.0)]
	);
	assert_eq!(rows_of(&layout, &out[1]), [row(DiffType::Insert, 0, 15.0), row(DiffType::Insert, 60_000, 1.0)]);
	assert_eq!(rows_of(&layout, &out[2]), [row(DiffType::Insert, 0, 16.0)]);
}

#[test]
fn two_members_with_a_window_at_the_same_start_keep_separate_state() {
	// Fails when every member store is scoped to one state id: the minute window folds into the second's row.
	let mut group = probe(1, group_with(OPEN));
	let layout = output_layout(&group);
	let first = TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build();
	let second = TestChangeBuilder::new().insert(input_row(2, "BTC", 1_500, 5.0)).build();

	let opened = group.apply_members(first).expect("a member node emits per member");
	let grown = group.apply_members(second).expect("a member node emits per member");

	for member in &opened {
		assert_eq!(rows_of(&layout, member), [row(DiffType::Insert, 0, 10.0)]);
	}
	assert_eq!(rows_of(&layout, &grown[0]), [row(DiffType::Insert, 1_000, 5.0)]);
	assert_eq!(rows_of(&layout, &grown[1]), [row(DiffType::Update, 0, 15.0)]);
	assert_eq!(rows_of(&layout, &grown[2]), [row(DiffType::Update, 0, 15.0)]);
	for state in STATES {
		assert!(state_keys_of(&group, state) > 0, "member state id {} must hold its own rows", state.0);
	}
	assert_eq!(state_keys_of(&group, OperatorId(1)), 1, "a member node keeps the pair's one cell row under its id");
}

#[test]
fn a_group_of_three_extracts_each_input_row_once_per_batch() {
	// Fails when extract runs inside the member loop: the count triples.
	let mut group = probe(701, group_with(OPEN));
	let input = TestChangeBuilder::new()
		.insert(input_row(1, "BTC", 0, 10.0))
		.insert(input_row(2, "BTC", 1_500, 5.0))
		.insert(input_row(3, "ETH", 90_000, 1.0))
		.insert(input_row(4, "ETH", 90_500, 2.0))
		.update(input_row(1, "BTC", 0, 10.0), input_row(1, "BTC", 0, 12.0))
		.build();

	let out = group.apply_members(input).expect("a member node emits per member");

	assert!(out.iter().all(|member| !member.diffs.is_empty()), "every member must fold the batch");
	assert_eq!(probe_log(OperatorId(701)).extracted_rows, 6, "four inserted rows plus both sides of one update");
}

#[test]
fn check_window_runs_once_per_member_and_one_refusal_fails_the_create() {
	// Fails when only member 0 is checked: a size the author refuses mounts as member 2.
	let _mounted = probe(702, group_with(OPEN));
	let refused = members_with(vec![tumbling(SIZES[0]), tumbling(SIZES[1]), tumbling(REFUSED_SIZE)], OPEN);

	let Err(err) = mounted::<PlainDriver<Probe>>(703, refused, input_fields()) else {
		panic!("create must fail when one member's window is refused");
	};

	assert_eq!(probe_log(OperatorId(702)).checked_sizes, SIZES.map(millis));
	assert!(err.to_string().contains("refuses a seven second window"), "expected the refusal, got: {err}");
	assert_eq!(probe_log(OperatorId(703)).checked_sizes, [SIZES[0], SIZES[1], REFUSED_SIZE].map(millis));
}

#[test]
fn a_member_list_with_a_rolling_member_is_refused_at_create() {
	// Fails when a rolling member is merged: it would run on a tumbling engine with a rolling size.
	let rolling = WindowKind::Rolling {
		size: WindowSize::Duration(millis(60_000)),
		lag: None,
		pane: None,
		on_empty: OnEmpty::Remove,
	};
	let with = members_with(vec![tumbling(SIZES[0]), rolling], OPEN);

	let Err(plain) = mounted::<PlainDriver<Probe>>(704, with.clone(), input_fields()) else {
		panic!("a plain driver must refuse a rolling member");
	};
	let Err(carry) = mounted::<CarryDriver<CarryProbe>>(705, with, input_fields()) else {
		panic!("a carry driver must refuse a rolling member");
	};

	assert!(plain.to_string().contains("member 1 holds a rolling window"), "got: {plain}");
	assert!(carry.to_string().contains("member 1 holds a rolling window"), "got: {carry}");
}

#[test]
fn an_empty_member_list_is_refused_at_create() {
	// Fails when an empty list mounts: the driver would hold no engine and feed no child.
	let with = members_with(Vec::new(), OPEN);

	let Err(plain) = mounted::<PlainDriver<Probe>>(706, with.clone(), input_fields()) else {
		panic!("a plain driver must refuse an empty member list");
	};
	let Err(carry) = mounted::<CarryDriver<CarryProbe>>(707, with, input_fields()) else {
		panic!("a carry driver must refuse an empty member list");
	};

	assert!(plain.to_string().contains("a member list holds no member"), "got: {plain}");
	assert!(carry.to_string().contains("a member list holds no member"), "got: {carry}");
}
