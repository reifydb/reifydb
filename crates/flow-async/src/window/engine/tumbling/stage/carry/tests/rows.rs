// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{ADD, BTC, Counted, DEL, ETH, Emitted, TICK, carried, seal_rows, staged, trade};
use crate::window::engine::EmitKind;

#[test]
fn a_refilled_window_is_not_listed_again_and_inserts_under_a_new_row() {
	// A refill must never reuse the withdrawn row number, otherwise a sink sees an insert for a row it removed.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let opened = trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 1.0)]);
	trade(&mut node, &mut members, &[(DEL, BTC, 0, 1, 1.0)]);

	let refilled = trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 2.0)]);

	assert_eq!(refilled[0].iter().map(|row| row.5).collect::<Vec<_>>(), vec![EmitKind::Insert]);
	assert_ne!(refilled[0][0].0, opened[0][0].0);
	assert_eq!(seal_rows(&mut members[0]), 1, "the window must stay listed exactly once");
}

#[test]
fn terminal_remove_after_restart_uses_persisted_last_output() {
	// Without this a restart withdraws a rebuilt value no sink holds.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 5.0)]);

	members[0].engine = staged();
	let withdrawn = trade(&mut node, &mut members, &[(DEL, BTC, 0, 1, 5.0)]);

	assert_eq!(withdrawn[0].len(), 1, "emptying the window emits exactly one terminal diff");
	assert_eq!(
		withdrawn[0][0].5,
		EmitKind::Remove,
		"the window emptied under retraction, so the last published row must be withdrawn"
	);
	assert_eq!(
		withdrawn[0][0].3,
		(5.0, None),
		"the withdrawn value is the persisted last output, recovered across the restart"
	);
}

#[test]
fn last_output_survives_lru_eviction() {
	// Without this a pair pushed out of memory by later pairs withdraws a value it never published.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let mut published: Vec<Emitted> = Vec::new();
	for pair in 1..=11u32 {
		let out = trade(&mut node, &mut members, &[(ADD, pair, 0, 1, f64::from(pair))]);
		if pair == 1 {
			published = out[0].clone();
		}
	}
	assert_eq!(published.len(), 1);
	assert_eq!(published[0].5, EmitKind::Insert);
	assert_eq!(published[0].3, (1.0, None));

	let withdrawn = trade(&mut node, &mut members, &[(DEL, 1, 0, 1, 1.0)]);

	assert_eq!(withdrawn[0].len(), 1, "emptying the evicted window emits exactly one terminal diff");
	assert_eq!(
		withdrawn[0][0].5,
		EmitKind::Remove,
		"the evicted window emptied under retraction, so the last published row must be withdrawn"
	);
	assert_eq!(
		withdrawn[0][0].3,
		(1.0, None),
		"the withdrawn value is the persisted last output of the pair, recovered after eviction"
	);
	assert_eq!(withdrawn[0][0].0, published[0].0, "the withdrawal targets the same row that was published");
}

#[test]
fn row_numbers_follow_the_arrival_order_across_groups_not_the_group_order() {
	// Without this row numbers follow the group order, so a replay numbers the same rows differently.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];

	let results = trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 0, 1, 1.0), (ADD, ETH, 0, 1, 2.0), (ADD, BTC, 1, 1, 3.0), (ADD, ETH, 1, 1, 4.0)],
	);

	assert_eq!(results[0].len(), 4, "every opened window publishes exactly once");
	assert!(
		results[0].iter().all(|row| row.5 == EmitKind::Insert),
		"every window is new, so every emit is an insert"
	);
	let mut by_row: Vec<(u64, u32, u64)> = results[0].iter().map(|row| (row.0, row.1, row.2)).collect();
	by_row.sort();
	let numbered: Vec<(u32, u64)> = by_row.into_iter().map(|(_, pair, window)| (pair, window)).collect();
	assert_eq!(
		numbered,
		vec![(BTC, 0), (ETH, 0), (BTC, 1), (ETH, 1)],
		"row numbers must rise in arrival order, interleaving the groups, exactly like the native window"
	);
}
