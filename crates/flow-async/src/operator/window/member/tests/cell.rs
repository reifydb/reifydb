// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	operator::state::{OperatorState, decode},
	pod::EncodedPodRow,
};
use reifydb_flow_window::{
	driver::seal_rows_per_fire::SealRowsPerFire, engine::tumbling::home::cell::stored::StoredCell,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::KeyspaceId,
	state::timer::{TimerKind, split_member_timer_key},
};
use reifydb_testing::engine::TestEngine;

use super::{
	Emitted, NODE, SIZES, STATES, Step, advance, apply, armed, armed_of_member, group_window, hex, insert,
	is_timer_row, keyspace_of, member_window, members_of, remove, single_window, tumbling, txn_at, update,
	window_rows,
};
use crate::{
	operator::{
		HostOperator, aggregation::accumulator::RowAccumulator, state::tests::scan_operator,
		window::operator::WindowOperator,
	},
	transaction::deferred::DeferredTransaction,
};

const HOUR_SEALED: i64 = 4_000_000;
const UNEVEN: [i64; 2] = [120_000, 300_000];
const SLICED_PAIRS: usize = SealRowsPerFire::MAX.rows() * 3 + 1;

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

fn assert_member_keeps_the_single_state(
	group_txn: &mut DeferredTransaction,
	single_txn: &mut DeferredTransaction,
	state: OperatorId,
) {
	// A member row the single lacks, or a non-slot row the member lacks, means the two states have drifted.
	let member = window_rows(group_txn, state);
	let single = window_rows(single_txn, state);
	for row in &member {
		assert!(
			single.contains(row),
			"state {}: the member holds a row the single window lacks: {row}",
			state.0
		);
	}
	for row in rows_without_slots(single_txn, state) {
		assert!(
			member.contains(&row),
			"state {}: the member lacks a row the single window keeps: {row}",
			state.0
		);
	}
}

fn sections(txn: &mut DeferredTransaction) -> Vec<Vec<(OperatorId, u64, String)>> {
	scan_operator(txn, NODE)
		.iter()
		.filter(|row| keyspace_of(&row.key) == Some(KeyspaceId::WINDOW_CELL))
		.map(|row| {
			let cell: StoredCell<RowAccumulator> =
				decode(&EncodedPodRow::from(row.bytes.clone())).expect("a cell row decodes");
			let cell = cell.into_cell();
			cell.sections
				.iter()
				.map(|section| {
					let slot = section.slot.encode_state().expect("a section slot encodes");
					(section.member, section.start, hex(slot.as_slice()))
				})
				.collect()
		})
		.collect()
}

fn cell_bytes(txn: &mut DeferredTransaction) -> usize {
	scan_operator(txn, NODE)
		.iter()
		.filter(|row| keyspace_of(&row.key) == Some(KeyspaceId::WINDOW_CELL))
		.map(|row| row.bytes.as_slice().len())
		.sum()
}

#[test]
fn a_group_of_three_writes_one_cell_row_per_pair_and_no_plain_slot_row() {
	// Fails when the group's home falls back to plain rows: each member writes one slot row per window again.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();

	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5)]);
	apply(&mut txn, &mut group, 1, vec![insert(3, 1, 700, 1)]);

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

fn trade_pairs(txn: &mut DeferredTransaction, group: &mut WindowOperator, first: usize, at_ms: i64) {
	// One batch per pair, otherwise all pairs share one seal queue row and a single slice takes them all.
	for pair in first..first + SLICED_PAIRS {
		let number = u64::try_from(pair).expect("a test pair fits in u64");
		let key = i32::try_from(pair).expect("a test pair fits in i32");
		apply(txn, group, pair, vec![insert(number, key, at_ms, 10)]);
	}
}

fn sliced(fired: &Emitted) -> bool {
	fired.fired.iter().any(|timer| timer.kind == TimerKind::SealSlice)
}

#[test]
fn the_longest_seal_deletes_every_stopped_cell_when_it_takes_many_slices() {
	// Fails when a later slice leaves the shorter members open: the cell is written back and never deleted.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	trade_pairs(&mut txn, &mut group, 0, 500);
	assert_eq!(rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(), SLICED_PAIRS);

	let fired = advance(&mut txn, &mut group, 3_601_000);

	assert!(sliced(&fired), "the pairs must not fit in one slice");
	assert_eq!(
		rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL).len(),
		0,
		"every member sealed every window of every pair, so no cell row may remain"
	);
}

#[test]
fn a_sliced_seal_keeps_the_cell_of_a_pair_with_an_open_window() {
	// Fails when a slice deletes or trims a cell whose windows are still open: the pair loses its totals.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	trade_pairs(&mut txn, &mut group, 0, 500);
	let stopped = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);
	trade_pairs(&mut txn, &mut group, SLICED_PAIRS, 600);
	trade_pairs(&mut txn, &mut group, SLICED_PAIRS, 3_700_000);
	let mut trading = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);
	trading.retain(|row| !stopped.contains(row));
	assert_eq!(trading.len(), SLICED_PAIRS);

	let fired = advance(&mut txn, &mut group, 3_601_000);

	assert!(sliced(&fired), "the pairs must not fit in one slice");
	let kept = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);
	for row in &trading {
		assert!(kept.contains(row), "a trading pair must keep its cell byte for byte: {row}");
	}
}

#[test]
fn a_shorter_members_sliced_seal_leaves_every_cell_as_it_was() {
	// Fails when a shorter member's slice loads the cells: its seal rewrites cells it has no part in.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	trade_pairs(&mut txn, &mut group, 0, 500);
	let cells = rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL);

	let fired = advance(&mut txn, &mut group, 5_000);

	assert!(sliced(&fired), "the pairs must not fit in one slice");
	assert!(fired.fired.iter().all(|timer| timer.key.as_slice() == [0]), "only member 0 has a timer due");
	assert_eq!(rows_in(&mut txn, NODE, KeyspaceId::WINDOW_CELL), cells);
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
		assert_member_keeps_the_single_state(&mut group_txn, &mut single_txn, state);
	}
	assert_eq!(compared, 11, "the steps must reach open, update, late row, both seals and rollover");
	assert_eq!(
		rows_in(&mut group_txn, NODE, KeyspaceId::WINDOW_CELL).len(),
		1,
		"the pair that keeps trading keeps its cell, the pair that stopped has none"
	);
}

#[test]
fn a_pair_that_keeps_trading_holds_one_section_per_member_and_its_older_windows_as_plain_rows() {
	// Fails when a rollover leaves the older section in the cell: every trade rewrites every unsealed window.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = group_window();
	let single_engine = TestEngine::new();
	let mut single_txn = txn_at(&single_engine, 1);
	let mut single = single_window(STATES[0].0, SIZES[0]);
	let mut flat = None;

	for (step, window) in (0..12i64).enumerate() {
		let number = u64::try_from(step).expect("a test step fits in u64") + 1;
		let diffs = vec![insert(number, 1, window * 1_000 + 500, 3)];
		apply(&mut group_txn, &mut group, step, diffs.clone());
		apply(&mut single_txn, &mut single, step, diffs);

		let cells = sections(&mut group_txn);
		assert_eq!(cells.len(), 1, "window {window}: the pair keeps one cell row");
		let mut members: Vec<OperatorId> = cells[0].iter().map(|(member, ..)| *member).collect();
		members.sort_unstable();
		assert_eq!(members, STATES, "window {window}: exactly one section per member");
		let bytes = cell_bytes(&mut group_txn);
		if step > 0 {
			assert_eq!(*flat.get_or_insert(bytes), bytes, "window {window}: the cell row must not grow");
		}
		let moved = rows_in(&mut group_txn, STATES[0], KeyspaceId::ACCUMULATOR);
		assert_eq!(moved.len(), step, "window {window}: every older window of the second is a plain row");
		let alone = rows_in(&mut single_txn, STATES[0], KeyspaceId::ACCUMULATOR);
		for row in &moved {
			assert!(alone.contains(row), "window {window}: a moved row must equal the single window's row");
		}
	}
}

#[test]
fn a_late_row_for_an_older_window_updates_its_plain_row_and_leaves_the_newer_section_alone() {
	// Fails when a late row enters the cell: it displaces the newer section or forks the older window's state.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = group_window();
	let single_engine = TestEngine::new();
	let mut single_txn = txn_at(&single_engine, 1);
	let mut single = single_window(STATES[0].0, SIZES[0]);
	for (step, at_ms) in [500, 1_500].into_iter().enumerate() {
		let number = u64::try_from(step).expect("a test step fits in u64") + 1;
		apply(&mut group_txn, &mut group, step, vec![insert(number, 1, at_ms, 10)]);
		apply(&mut single_txn, &mut single, step, vec![insert(number, 1, at_ms, 10)]);
	}
	let section_of_the_second = |txn: &mut DeferredTransaction| -> Vec<(OperatorId, u64, String)> {
		sections(txn).concat().into_iter().filter(|(member, ..)| *member == STATES[0]).collect()
	};
	let newer = section_of_the_second(&mut group_txn);
	let before = rows_in(&mut group_txn, STATES[0], KeyspaceId::ACCUMULATOR);
	assert_eq!((newer.len(), before.len()), (1, 1), "the newer window is the section, the older a plain row");

	let late = apply(&mut group_txn, &mut group, 2, vec![insert(3, 1, 600, 5)]);
	let alone = apply(&mut single_txn, &mut single, 2, vec![insert(3, 1, 600, 5)]);

	assert_eq!(late.target(0), alone.target(0), "the late row emits what the single window emits");
	assert!(!alone.target(0).is_empty(), "the older window is admitted and publishes its new total");
	assert_eq!(section_of_the_second(&mut group_txn), newer, "the newer section must stay as it was");
	let after = rows_in(&mut group_txn, STATES[0], KeyspaceId::ACCUMULATOR);
	assert_eq!(after.len(), 1, "the late row must not open a second plain row");
	assert_ne!(after, before, "the late row must land in the older window's plain row");
	let single_rows = rows_in(&mut single_txn, STATES[0], KeyspaceId::ACCUMULATOR);
	assert!(single_rows.contains(&after[0]), "the plain row must equal the single window's row");
}

#[test]
fn two_members_that_roll_over_in_one_batch_each_write_their_older_window_as_a_plain_row() {
	// Fails when an evicted section is dropped unwritten: an open window loses its total and row number.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = group_window();
	apply(&mut group_txn, &mut group, 0, vec![insert(1, 1, 500, 10)]);
	apply(&mut group_txn, &mut group, 1, vec![insert(2, 1, 60_500, 4)]);

	for (state, size) in STATES.into_iter().zip(SIZES).take(2) {
		let single_engine = TestEngine::new();
		let mut single_txn = txn_at(&single_engine, 1);
		let mut single = single_window(state.0, size);
		apply(&mut single_txn, &mut single, 0, vec![insert(1, 1, 500, 10)]);
		let older = rows_in(&mut single_txn, state, KeyspaceId::ACCUMULATOR);
		assert_eq!(
			rows_in(&mut group_txn, state, KeyspaceId::ACCUMULATOR),
			older,
			"state {}: the older window is a plain row with the single window's bytes",
			state.0
		);
	}
	assert!(rows_in(&mut group_txn, STATES[2], KeyspaceId::ACCUMULATOR).is_empty(), "the hour did not roll over");
	let cells = sections(&mut group_txn);
	assert_eq!(cells.len(), 1, "one cell row for the pair");
	assert_eq!(cells[0].len(), 3, "one section per member");
}

#[test]
fn a_sealed_section_that_rolls_over_is_dropped_and_never_written_as_a_plain_row() {
	// Fails when a sealed section is moved out: its plain row lands after the forget pass and stays for good.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10)]);
	advance(&mut txn, &mut group, 5_000);

	apply(&mut txn, &mut group, 1, vec![insert(2, 1, 5_500, 1)]);

	assert!(
		rows_in(&mut txn, STATES[0], KeyspaceId::ACCUMULATOR).is_empty(),
		"the sealed second must not come back as a plain row"
	);
	let held: Vec<(OperatorId, u64, String)> =
		sections(&mut txn).concat().into_iter().filter(|(member, ..)| *member == STATES[0]).collect();
	assert_eq!(held.len(), 1, "the second keeps its newest window only");
}

fn evicting_steps() -> Vec<Step> {
	vec![
		Step::Batch(vec![insert(1, 1, 500, 10), insert(2, 2, 700, 5)]),
		Step::Batch(vec![update(1, 1, 500, 10, 12)]),
		Step::Batch(vec![insert(3, 1, 1_500, 7)]),
		Step::Batch(vec![insert(4, 1, 600, 2)]),
		Step::Batch(vec![remove(4, 1, 600, 2)]),
		Step::Watermark(1_500),
		Step::Batch(vec![insert(5, 1, 650, 99)]),
		Step::Batch(vec![insert(6, 1, 1_600, 1)]),
		Step::Watermark(5_000),
		Step::Batch(vec![insert(7, 1, 1_700, 99)]),
		Step::Batch(vec![insert(8, 1, 7_000, 3)]),
		Step::Batch(vec![insert(9, 1, 61_000, 3)]),
		Step::Batch(vec![insert(10, 1, 7_100, 4)]),
		Step::Watermark(70_000),
		Step::Batch(vec![insert(11, 1, 71_000, 1)]),
	]
}

#[test]
fn a_cell_group_equals_its_single_windows_through_rollover_late_rows_and_the_seal_of_moved_windows() {
	// Fails when a moved window loses its row number, first time or total on its way out of the cell.
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = group_window();
	let run = |txn: &mut DeferredTransaction, operator: &mut WindowOperator| -> Vec<Emitted> {
		evicting_steps()
			.into_iter()
			.enumerate()
			.map(|(index, step)| match step {
				Step::Batch(diffs) => apply(txn, operator, index, diffs),
				Step::Watermark(at) => advance(txn, operator, at),
			})
			.collect()
	};
	let mut compared = 0;

	let grouped = run(&mut group_txn, &mut group);

	for (member, (state, size)) in STATES.into_iter().zip(SIZES).enumerate() {
		let single_engine = TestEngine::new();
		let mut single_txn = txn_at(&single_engine, 1);
		let mut single = single_window(state.0, size);
		let alone = run(&mut single_txn, &mut single);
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
		assert_member_keeps_the_single_state(&mut group_txn, &mut single_txn, state);
		let index = u8::try_from(member).expect("a test member fits in a byte");
		assert_eq!(
			armed_of_member(&mut group_txn, index),
			armed(&mut single_txn, state),
			"member {member} keeps the timers the single window keeps"
		);
	}
	assert_eq!(compared, 34, "the steps must reach rollover, late rows into moved windows, both seals and reopen");
}
