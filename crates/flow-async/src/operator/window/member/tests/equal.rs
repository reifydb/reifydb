// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::state::timer::{TimerKind, split_member_timer_key};
use reifydb_test_harness::engine::TestEngine;

use super::{
	NODE, SIZES, STATES, advance, apply, armed, armed_of_member, drive, group_window, insert, single_window,
	txn_at, user_values, window_rows,
};
use crate::operator::HostOperator;

#[test]
fn a_member_node_emits_and_stores_what_three_single_windows_do_over_the_same_input() {
	// Fails when members share an engine or a row number counter: rows or numbers leave the single windows'.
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
			window_rows(&mut single_txn, state),
			"member {member} stores byte for byte what the single window stores under the same id"
		);
		let index = u8::try_from(member).expect("a test member fits in a byte");
		assert_eq!(
			armed_of_member(&mut group_txn, index),
			armed(&mut single_txn, state),
			"member {member} keeps the timers the single window keeps"
		);
		assert!(armed(&mut group_txn, state).is_empty(), "no timer lives under a member state id");
	}
	assert_eq!(compared, 16, "the steps must reach open, update, remove, reopen, late row and seal");
	assert!(window_rows(&mut group_txn, NODE).is_empty(), "the node id holds timers only");
}

#[test]
fn each_member_seals_at_its_own_time_and_a_fired_timer_touches_its_member_only() {
	// Fails when the member byte leaves the timer key: a seal reaches the wrong member or names none.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	let held = |txn: &mut _| STATES.map(|state| window_rows(txn, state));

	apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10)]);
	let mut keys: Vec<Vec<u8>> = armed(&mut txn, NODE).into_iter().map(|(_, _, key)| key).collect();
	keys.sort();
	assert_eq!(keys, [vec![0], vec![1], vec![2]], "each member arms its seal under its own byte");
	let opened = held(&mut txn);

	let fired = advance(&mut txn, &mut group, 5_000);
	assert!(!fired.fired.is_empty(), "the one second window's seal is due");
	assert!(fired.fired.iter().all(|timer| timer.key.as_slice() == [0]), "only member 0 has a timer due");
	let after_second = held(&mut txn);
	assert_ne!(after_second[0], opened[0], "member 0 sealed its window");
	assert_eq!(after_second[1..], opened[1..], "the minute and the hour members are untouched");
	let late = apply(&mut txn, &mut group, 1, vec![insert(2, 1, 600, 5)]);
	assert!(late.target(0).is_empty(), "the sealed one second window refuses the late row");
	assert_eq!(user_values(&group, &late.target(1)), user_values(&group, &late.target(2)));
	assert_eq!(late.target(1).len(), 1, "the minute window is still open and takes the row");

	let open = held(&mut txn);
	let fired = advance(&mut txn, &mut group, 70_000);
	assert!(fired.fired.iter().all(|timer| timer.key.as_slice() == [1]), "only member 1 has a timer due");
	let after_minute = held(&mut txn);
	assert_ne!(after_minute[1], open[1], "member 1 sealed its window");
	assert_eq!(after_minute[2], open[2], "the hour member is untouched");
	let later = apply(&mut txn, &mut group, 2, vec![insert(3, 1, 700, 1)]);
	assert!(later.target(0).is_empty() && later.target(1).is_empty(), "both sealed members refuse the row");
	assert_eq!(later.target(2).len(), 1, "the hour window is still open and takes the row");
	let drops = group.sample().expect("a window reports a sample").drops;
	assert_eq!(drops.rows_in_sealed_windows, Some(3), "one refusal for the second, two for the minute");
}
