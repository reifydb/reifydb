// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{ADD, BTC, Counted, DEL, ETH, Emitted, TICK, carried, seal_rows, staged, trade};
use crate::engine::EmitKind;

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
fn a_batch_emits_its_own_windows_in_arrival_order_and_the_rewritten_later_ones_after_them() {
	// Without this the emit order follows the group order of the carry walk, so two runs write different rows.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let open: Vec<_> =
		[BTC, ETH].into_iter().flat_map(|pair| (0..3).map(move |at| (ADD, pair, at, 1, 1.0))).collect();
	trade(&mut node, &mut members, &open);

	let results =
		trade(&mut node, &mut members, &[(ADD, ETH, 1, 2, 5.0), (ADD, BTC, 1, 2, 5.0), (ADD, ETH, 0, 2, 5.0)]);

	let emitted: Vec<(u32, u64)> = results[0].iter().map(|row| (row.1, row.2)).collect();
	assert_eq!(emitted, vec![(ETH, 1), (BTC, 1), (ETH, 0), (BTC, 2), (ETH, 2)]);
}

#[test]
fn a_carry_batch_names_the_place_of_each_window_that_had_no_row() {
	// Without the right place another window is listed for sealing, so the new one keeps its state forever.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 1.0)]);
	assert_eq!(members[0].engine.opened(), &[0], "precondition: the first window is new");

	trade(&mut node, &mut members, &[(ADD, BTC, 0, 2, 2.0), (ADD, ETH, 0, 1, 3.0), (ADD, BTC, 1, 1, 4.0)]);

	assert_eq!(
		members[0].engine.opened(),
		&[1, 2],
		"only the two windows with no row may be named, each by its own place in the batch"
	);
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
