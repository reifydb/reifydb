// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::KeyspaceId,
	state::timer::{TimerKind, split_member_timer_key},
};
use reifydb_test_harness::engine::TestEngine;

use super::{
	Emitted, NODE, SIZES, STATES, Step, advance, apply, armed, armed_of_member, group_window, hex, insert,
	is_timer_row, keyspace_of, member_window, members_of, remove, single_window, tumbling, txn_at, update,
	window_rows,
};
use crate::{
	operator::{HostOperator, state::tests::scan_operator, window::operator::WindowOperator},
	transaction::deferred::DeferredTransaction,
};

const HOUR_SEALED: i64 = 4_000_000;
const UNEVEN: [i64; 2] = [120_000, 300_000];

fn steps() -> Vec<Step> {
	vec![
		Step::Batch(vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5)]),
		Step::Batch(vec![update(1, 1, 500, 10, 12)]),
		Step::Batch(vec![remove(2, 2, 1_500, 5)]),
		Step::Batch(vec![insert(3, 2, 1_600, 7)]),
		Step::Watermark(70_000),
		Step::Batch(vec![insert(4, 1, 700, 99)]),
		Step::Batch(vec![insert(5, 1, 800, 1)]),
		Step::Batch(vec![insert(6, 1, 70_500, 1)]),
		Step::Watermark(HOUR_SEALED),
		Step::Batch(vec![insert(7, 1, 900, 1)]),
		Step::Batch(vec![insert(8, 1, 4_000_100, 3)]),
	]
}

fn drive(txn: &mut DeferredTransaction, operator: &mut WindowOperator) -> Vec<Emitted> {
	steps().into_iter()
		.enumerate()
		.map(|(index, step)| match step {
			Step::Batch(diffs) => apply(txn, operator, index, diffs),
			Step::Watermark(at) => advance(txn, operator, at),
		})
		.collect()
}

fn rows_in(txn: &mut DeferredTransaction, operator: OperatorId, keyspace: KeyspaceId) -> Vec<String> {
	let mut rows: Vec<String> = scan_operator(txn, operator)
		.iter()
		.filter(|row| keyspace_of(&row.key) == Some(keyspace))
		.map(|row| format!("{}={}", hex(row.key.encode().as_slice()), hex(row.bytes.as_slice())))
		.collect();
	rows.sort();
	rows
}

fn rows_without_slots(txn: &mut DeferredTransaction, operator: OperatorId) -> Vec<String> {
	let mut rows: Vec<String> = scan_operator(txn, operator)
		.iter()
		.filter(|row| !is_timer_row(&row.key) && keyspace_of(&row.key) != Some(KeyspaceId::ACCUMULATOR))
		.map(|row| format!("{}={}", hex(row.key.encode().as_slice()), hex(row.bytes.as_slice())))
		.collect();
	rows.sort();
	rows
}

#[test]
fn a_group_of_three_writes_one_cell_row_per_pair_and_no_plain_slot_row() {
	// Fails when the group's home falls back to plain rows: each member writes one slot row per window again.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();

	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5)]);
	apply(&mut txn, &mut group, 1, vec![insert(3, 1, 70_500, 1)]);

	assert_eq!(rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(), 2, "one cell row per pair under the node");
	for state in STATES {
		assert!(
			rows_in(&mut txn, state, KeyspaceId::ACCUMULATOR).is_empty(),
			"member state {} must hold no plain slot row",
			state.0
		);
		assert!(rows_in(&mut txn, state, KeyspaceId::WINDOW_CELL).is_empty(), "a cell lives under the node id");
	}
}

#[test]
fn a_cell_group_emits_what_three_single_windows_emit_through_seal_and_rollover() {
	// Fails when two members share one section: a member publishes another member's total, row or first time.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = group_window();
	let mut compared = 0;

	let grouped = drive(&mut group_txn, &mut group);

	for (member, (state, size)) in STATES.into_iter().zip(SIZES).enumerate() {
		let single_engine = TestEngine::new();
		let mut single_txn = txn_at(&single_engine, 1);
		let mut single = single_window(state.0, size);
		let alone = drive(&mut single_txn, &mut single);
		assert_eq!(grouped.len(), alone.len());
		for (step, (grouped, alone)) in grouped.iter().zip(&alone).enumerate() {
			assert_eq!(grouped.target(member), alone.target(0), "step {step}, member {member}");
			let fired: Vec<(TimerKind, Vec<u8>)> = grouped
				.fired
				.iter()
				.filter_map(|timer| {
					let (index, rest) = split_member_timer_key(timer.key.as_slice())?;
					(usize::from(index) == member).then(|| (timer.kind, rest.to_vec()))
				})
				.collect();
			let fired_alone: Vec<(TimerKind, Vec<u8>)> =
				alone.fired.iter().map(|timer| (timer.kind, timer.key.to_vec())).collect();
			assert_eq!(fired, fired_alone, "step {step}, member {member} fires what the single fires");
			compared += alone.target(0).len();
		}
		assert_eq!(
			window_rows(&mut group_txn, state),
			rows_without_slots(&mut single_txn, state),
			"member {member} keeps under its id what the single window keeps, less the slot rows"
		);
		let index = u8::try_from(member).expect("a test member fits in a byte");
		assert_eq!(
			armed_of_member(&mut group_txn, index),
			armed(&mut single_txn, state),
			"member {member} keeps the timers the single window keeps"
		);
	}
	assert_eq!(compared, 20, "the steps must reach open, update, remove, reopen, late row, seal and rollover");
}

#[test]
fn a_late_row_for_a_window_whose_section_was_dropped_is_refused_and_not_reopened() {
	// Fails when the ledger check is skipped: the dropped window comes back as a new window with a new row.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10)]);
	advance(&mut txn, &mut group, 5_000);
	let cell_at_seal = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);

	let dropping = apply(&mut txn, &mut group, 1, vec![insert(2, 1, 600, 5)]);
	assert!(dropping.target(0).is_empty(), "the sealed one second window refuses the late row");
	let cell_after_drop = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);
	assert_ne!(cell_after_drop, cell_at_seal, "the load must have dropped the sealed section");

	let late = apply(&mut txn, &mut group, 2, vec![insert(3, 1, 700, 1)]);
	assert!(late.target(0).is_empty(), "the dropped one second window must stay refused");
	assert_eq!(late.target(1).len(), 1, "the minute window is still open and takes the row");
	let drops = group.sample().expect("a window reports a sample").drops;
	assert_eq!(drops.rows_in_sealed_windows, Some(2), "both late rows are counted as refused by the second");
}

#[test]
fn the_longest_members_seal_deletes_the_cell_of_a_pair_with_no_open_window() {
	// Fails when the cell is never deleted: a pair that stops trading keeps its cell row for good.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5)]);
	apply(&mut txn, &mut group, 1, vec![insert(3, 1, 3_700_000, 1)]);
	assert_eq!(rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(), 2);

	advance(&mut txn, &mut group, 70_000);
	assert_eq!(rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(), 2, "the minute's seal deletes no cell");

	advance(&mut txn, &mut group, 3_601_000);
	assert_eq!(
		rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(),
		1,
		"the hour sealed: the cell of the pair that stopped is gone, the trading pair keeps its cell"
	);
}

#[test]
fn a_shorter_members_seal_leaves_the_cell_as_it_was() {
	// Fails when every member's seal loads the cell: the second's seal rewrites the cell it has no part in.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10)]);
	let cell = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);

	let fired = advance(&mut txn, &mut group, 5_000);

	assert!(!fired.fired.is_empty(), "the one second window's seal is due");
	assert!(fired.fired.iter().all(|timer| timer.key.as_slice() == [0]), "only member 0 has a timer due");
	assert_eq!(rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL), cell);
}

#[test]
fn a_group_of_one_writes_under_its_member_id_what_a_single_window_writes() {
	// Fails when a group of one is housed in a cell: its slot rows leave the member id for a cell row.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = member_window(members_of(vec![tumbling(SIZES[0])])).expect("the node builds");
	let single_engine = TestEngine::new();
	let mut single_txn = txn_at(&single_engine, 1);
	let mut single = single_window(STATES[0].0, SIZES[0]);

	let grouped = drive(&mut group_txn, &mut group);
	let alone = drive(&mut single_txn, &mut single);

	for (step, (grouped, alone)) in grouped.iter().zip(&alone).enumerate() {
		assert_eq!(grouped.target(0), alone.target(0), "step {step}");
	}
	assert_eq!(
		window_rows(&mut group_txn, STATES[0]),
		window_rows(&mut single_txn, STATES[0]),
		"a group of one keeps the single window's rows byte for byte"
	);
	assert!(!rows_in(&mut group_txn, STATES[0], KeyspaceId::ACCUMULATOR).is_empty(), "plain slot rows");
	assert!(rows_in(&mut group_txn, NODE, KeyspaceId::WINDOW_CELL).is_empty(), "a group of one writes no cell");
	assert!(rows_in(&mut single_txn, STATES[0], KeyspaceId::WINDOW_CELL).is_empty(), "a single writes no cell");
}

fn uneven_window() -> WindowOperator {
	member_window(members_of(UNEVEN.into_iter().map(tumbling).collect())).expect("the uneven group must build")
}

fn uneven_steps() -> Vec<Step> {
	vec![
		Step::Batch(vec![insert(1, 1, 270_000, 10), insert(2, 2, 280_000, 5)]),
		Step::Batch(vec![update(1, 1, 270_000, 10, 12)]),
		Step::Batch(vec![insert(3, 1, 310_000, 7)]),
		Step::Watermark(301_000),
		Step::Batch(vec![insert(4, 1, 100_000, 99)]),
		Step::Batch(vec![insert(5, 1, 370_000, 1)]),
		Step::Watermark(361_000),
		Step::Batch(vec![insert(6, 1, 350_000, 99)]),
		Step::Watermark(601_000),
		Step::Batch(vec![insert(7, 1, 610_000, 3)]),
	]
}

fn drive_uneven(txn: &mut DeferredTransaction, operator: &mut WindowOperator) -> Vec<Emitted> {
	uneven_steps()
		.into_iter()
		.enumerate()
		.map(|(index, step)| match step {
			Step::Batch(diffs) => apply(txn, operator, index, diffs),
			Step::Watermark(at) => advance(txn, operator, at),
		})
		.collect()
}

#[test]
fn a_window_that_outlives_the_longest_members_window_takes_the_cell_with_it_at_its_seal() {
	// Fails without the outlives rule: the five minute seal came first, so the stopped pair's cell stays for good.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = uneven_window();
	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 270_000, 10)]);

	advance(&mut txn, &mut group, 301_000);
	assert_eq!(
		rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(),
		1,
		"the five minutes sealed while the two minute window from minute four is still open"
	);

	advance(&mut txn, &mut group, 361_000);
	assert!(
		rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).is_empty(),
		"both members sealed every window of the pair, so no cell row may remain"
	);
}

#[test]
fn an_uneven_cell_group_emits_what_its_two_single_windows_emit_while_the_pair_keeps_trading() {
	// Fails when the outliving window's seal drops an open section: a member loses a total, row or first time.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = uneven_window();
	let mut compared = 0;

	let grouped = drive_uneven(&mut group_txn, &mut group);

	for (member, (state, size)) in STATES.into_iter().zip(UNEVEN).enumerate() {
		let single_engine = TestEngine::new();
		let mut single_txn = txn_at(&single_engine, 1);
		let mut single = single_window(state.0, size);
		let alone = drive_uneven(&mut single_txn, &mut single);
		assert_eq!(grouped.len(), alone.len());
		for (step, (grouped, alone)) in grouped.iter().zip(&alone).enumerate() {
			assert_eq!(grouped.target(member), alone.target(0), "step {step}, member {member}");
			compared += alone.target(0).len();
		}
		assert_eq!(
			window_rows(&mut group_txn, state),
			rows_without_slots(&mut single_txn, state),
			"member {member} keeps under its id what the single window keeps, less the slot rows"
		);
	}
	assert_eq!(compared, 11, "the steps must reach open, update, late row, both seals and rollover");
	assert_eq!(
		rows_in(&mut group_txn, NODE, KeyspaceId::WINDOW_CELL).len(),
		1,
		"the pair that keeps trading keeps its cell, the pair that stopped has none"
	);
}
