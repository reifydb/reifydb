// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb_core::key::operator::keyspace::due::FORGOTTEN_AT_FLUSH;
use reifydb_value::factory::time::millis;

use super::{
	ADD, BTC, Carried, Counted, DEL, ETH, TICK, WINDOW, batched, carried, cell, close, earliest, forget_pass, kept,
	mapped, never_sealing, order, queue, seal_rows, staged, trade,
};

const SOL: u32 = 3;

fn open(node: &mut Counted, members: &mut [Carried], pair: u32, windows: Range<u64>) {
	for window in windows {
		trade(node, members, &[(ADD, pair, window, 1, window as f64 + 1.0)]);
	}
}

#[test]
fn a_pair_that_trades_again_after_all_its_windows_sealed_is_sealed_again() {
	// Without this a pair that returns after a pause keeps the window it opened for ever.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..1);
	open(&mut node, &mut members, ETH, 0..1);
	close(&mut node, &mut members, 0, 1);
	forget_pass(&mut node, &mut members, 0);
	assert!(
		kept(&mut node, &mut members[0], BTC, 0..1).is_empty(),
		"precondition: every first window must be sealed"
	);

	open(&mut node, &mut members, BTC, 3..4);
	assert_eq!(
		kept(&mut node, &mut members[0], BTC, 0..4),
		[3],
		"precondition: the returning pair must hold one open window"
	);
	close(&mut node, &mut members, 0, 4);
	forget_pass(&mut node, &mut members, 0);

	assert!(kept(&mut node, &mut members[0], BTC, 0..4).is_empty());
	assert!(cell(&mut node, BTC).is_none() && cell(&mut node, ETH).is_none(), "a sealed pair must leave no cell");
	assert_eq!(seal_rows(&mut members[0]), 0);
}

#[test]
fn a_seal_reads_no_window_row_and_no_cell_however_many_pairs_it_seals() {
	// Otherwise a seal costs one read per pair, and a seal burst grows with every known pair.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	for pair in 1..11 {
		open(&mut node, &mut members, pair, 0..2);
	}
	assert!(seal_rows(&mut members[0]) > 0, "precondition: the opened windows are listed for the seal");
	node.reset();
	members[0].store.reset();

	close(&mut node, &mut members, 0, 2);

	assert_eq!(seal_rows(&mut members[0]), 0, "precondition: every opened window sealed");
	assert!(members[0].store.window_reads().is_empty(), "a seal must read no window row");
	assert_eq!(node.gets.iter().flatten().count(), 0, "a seal must read no cell");
}

#[test]
fn a_pair_lists_each_window_once_per_start_and_batch() {
	// Without this a window is listed twice, or a seal leaves a due row of a window it closed.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..3);
	open(&mut node, &mut members, ETH, 0..1);
	assert_eq!(seal_rows(&mut members[0]), 4, "one row per start and batch");
	assert_eq!(earliest(&mut members[0]), Some(order(0)));

	close(&mut node, &mut members, 0, 2);
	forget_pass(&mut node, &mut members, 0);

	assert_eq!(seal_rows(&mut members[0]), 1, "a seal must take every row below it");
	assert_eq!(earliest(&mut members[0]), Some(order(2)));

	open(&mut node, &mut members, ETH, 3..4);
	assert_eq!(seal_rows(&mut members[0]), 2, "a window opened after a seal must be listed");

	close(&mut node, &mut members, 0, 10);
	forget_pass(&mut node, &mut members, 0);

	assert_eq!(seal_rows(&mut members[0]), 0);
	assert_eq!(earliest(&mut members[0]), None);
	assert!(kept(&mut node, &mut members[0], BTC, 0..10).is_empty());
	assert!(kept(&mut node, &mut members[0], ETH, 0..10).is_empty());
}

#[test]
fn the_earliest_seal_is_answered_from_memory_until_the_oldest_due_row_moves() {
	// Without this every trade of a later pair pays a range read for an answer that did not move.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..1);
	open(&mut node, &mut members, ETH, 1..2);
	assert_eq!(earliest(&mut members[0]), Some(order(0)));
	assert!(members[0].store.ranges > 0, "precondition: the first answer must come from the store");

	trade(&mut node, &mut members, &[(ADD, BTC, 0, 2, 2.0)]);
	open(&mut node, &mut members, SOL, 2..3);
	members[0].store.ranges = 0;
	let grounding = usize::from(cfg!(reifydb_assertions));
	assert_eq!(earliest(&mut members[0]), Some(order(0)));
	assert_eq!(
		members[0].store.ranges, grounding,
		"a later pair must not send the engine back to the store, past the one read its own assertion makes"
	);

	close(&mut node, &mut members, 0, 1);

	assert_eq!(
		earliest(&mut members[0]),
		Some(order(1)),
		"once the oldest row is sealed away the answer must move to the next pair"
	);
}

#[test]
fn a_late_row_that_opens_an_older_window_lists_it_and_lowers_the_earliest_seal() {
	// Without this a window opened below the oldest listed one never seals.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 2..3);
	assert_eq!(earliest(&mut members[0]), Some(order(2)));

	open(&mut node, &mut members, BTC, 0..1);

	assert_eq!(seal_rows(&mut members[0]), 2, "each opened window must own a row");
	assert_eq!(earliest(&mut members[0]), Some(order(0)));
	assert_eq!(
		staged().earliest_seal(&mut members[0].store).expect("the earliest seal reads"),
		Some(order(0)),
		"the stored row must agree with the engine's memory"
	);
}

#[test]
fn a_retraction_that_empties_the_oldest_window_keeps_it_listed_until_its_seal() {
	// Without this an emptied window drops off the seal index and its row is never freed.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..2);
	assert_eq!(earliest(&mut members[0]), Some(order(0)));

	trade(&mut node, &mut members, &[(DEL, BTC, 0, 1, 1.0)]);

	assert_eq!(seal_rows(&mut members[0]), 2, "an emptied window must stay listed");
	assert_eq!(earliest(&mut members[0]), Some(order(0)));
	assert_eq!(
		staged().earliest_seal(&mut members[0].store).expect("the earliest seal reads"),
		Some(order(0)),
		"the stored row must agree with the engine's memory"
	);
}

#[test]
fn a_retraction_that_empties_the_only_window_keeps_it_listed_until_its_seal() {
	// Without this the only window of a pair is unlisted by its own retraction and never seals.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..1);
	assert_eq!(earliest(&mut members[0]), Some(order(0)));

	trade(&mut node, &mut members, &[(DEL, BTC, 0, 1, 1.0)]);

	assert_eq!(seal_rows(&mut members[0]), 1);
	assert_eq!(earliest(&mut members[0]), Some(order(0)));
}

#[test]
fn a_window_emptied_before_its_seal_is_still_freed_by_it() {
	// An emptied window must stay in the fold, otherwise its row is left behind for good.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..1);
	trade(&mut node, &mut members, &[(DEL, BTC, 0, 1, 1.0)]);
	assert_eq!(
		kept(&mut node, &mut members[0], BTC, 0..1),
		[0],
		"precondition: the emptied window keeps its row until it seals"
	);

	close(&mut node, &mut members, 0, 1);
	forget_pass(&mut node, &mut members, 0);

	assert!(kept(&mut node, &mut members[0], BTC, 0..1).is_empty());
	assert!(cell(&mut node, BTC).is_none());
	assert_eq!(seal_rows(&mut members[0]), 0);
}

#[test]
fn a_seal_folds_every_window_below_the_output_watermark_of_every_group_and_forgets_its_rows() {
	// Without this a seal frees the windows of one pair only, or leaves a mapping for a window it folded.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	for window in 0..10 {
		open(&mut node, &mut members, BTC, window..window + 1);
		open(&mut node, &mut members, ETH, window..window + 1);
	}
	let held = |node: &mut Counted, member: &mut Carried| {
		(
			kept(node, member, BTC, 0..10).len() + kept(node, member, ETH, 0..10).len(),
			mapped(member, BTC, 0..10).len() + mapped(member, ETH, 0..10).len(),
		)
	};
	assert_eq!(
		held(&mut node, &mut members[0]),
		(20, 0),
		"carry keeps rows in its window slots, never in mappings"
	);

	close(&mut node, &mut members, 0, 5);
	forget_pass(&mut node, &mut members, 0);

	assert_eq!(kept(&mut node, &mut members[0], BTC, 0..10), [5, 6, 7, 8, 9]);
	assert_eq!(kept(&mut node, &mut members[0], ETH, 0..10), [5, 6, 7, 8, 9]);
	assert_eq!(held(&mut node, &mut members[0]).1, 0, "a seal must not leave a mapping for a folded window");
	assert!(
		cell(&mut node, BTC).is_some() && cell(&mut node, ETH).is_some(),
		"a group with live windows keeps its cell"
	);
}

#[test]
fn a_seal_keeps_the_window_that_starts_exactly_at_the_output_watermark() {
	// Without this the first admitted window is sealed one window early and loses its rows.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..3);

	close(&mut node, &mut members, 0, 1);
	forget_pass(&mut node, &mut members, 0);

	assert_eq!(kept(&mut node, &mut members[0], BTC, 0..3), [1, 2], "only the window below first admitted folds");
}

#[test]
fn a_group_that_appears_after_every_other_went_idle_still_folds() {
	// Without this a pair that first trades after the others sealed is never sealed itself.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..3);
	close(&mut node, &mut members, 0, 10);
	forget_pass(&mut node, &mut members, 0);
	open(&mut node, &mut members, ETH, 20..24);
	assert_eq!(
		(
			kept(&mut node, &mut members[0], BTC, 0..3).len(),
			kept(&mut node, &mut members[0], ETH, 20..24).len()
		),
		(0, 4),
		"precondition: only ETH's four windows hold rows"
	);

	close(&mut node, &mut members, 0, 30);
	forget_pass(&mut node, &mut members, 0);

	assert!(
		kept(&mut node, &mut members[0], ETH, 20..24).is_empty(),
		"ETH's windows are all below first admitted and must fold"
	);
}

#[test]
fn successive_seals_keep_folding_as_the_output_watermark_rises() {
	// Without this a second seal at a higher watermark frees nothing, or a repeat frees a live window.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..10);

	close(&mut node, &mut members, 0, 3);
	forget_pass(&mut node, &mut members, 0);
	assert_eq!(kept(&mut node, &mut members[0], BTC, 0..10).len(), 7);
	close(&mut node, &mut members, 0, 3);
	forget_pass(&mut node, &mut members, 0);
	assert_eq!(
		kept(&mut node, &mut members[0], BTC, 0..10).len(),
		7,
		"a repeat at the same first admitted changes nothing"
	);
	close(&mut node, &mut members, 0, 6);
	forget_pass(&mut node, &mut members, 0);

	assert_eq!(
		kept(&mut node, &mut members[0], BTC, 0..10).len(),
		4,
		"a higher first admitted must fold the newly sealed windows"
	);
}

#[test]
fn a_forgetting_store_gets_one_marker_per_closed_window_and_keeps_the_rows_for_the_flush() {
	// A queue row without the marker would be drained inline instead of by the store's flush.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	members[0].store.forgets = true;
	open(&mut node, &mut members, BTC, 0..10);

	let pending = close(&mut node, &mut members, 0, 5);

	assert!(!pending, "a store that forgets at flush must not ask for a forget pass");
	assert_eq!(queue(&mut members[0]), vec![FORGOTTEN_AT_FLUSH.to_vec(); 5], "every closed window must be named");
	assert_eq!(kept(&mut node, &mut members[0], BTC, 0..10).len(), 10, "the rows belong to the flush now");
	assert!(mapped(&mut members[0], BTC, 0..10).is_empty(), "carry writes no mapping for the flush to carry");
	assert!(cell(&mut node, BTC).is_some(), "the group itself stays open");
}

#[test]
fn a_store_that_cannot_forget_at_flush_queues_no_marker_and_the_forget_pass_deletes_the_rows() {
	// Without this a store with no flush forgetting keeps the rows of every sealed window for ever.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	open(&mut node, &mut members, BTC, 0..10);

	let pending = close(&mut node, &mut members, 0, 5);

	assert!(pending, "a store that cannot forget at flush must ask for a forget pass");
	assert_eq!(batched(&mut members[0]), 5, "every closed window must be queued");
	assert!(queue(&mut members[0]).is_empty(), "a marker here leaves the rows to a flush that never comes");

	forget_pass(&mut node, &mut members, 0);

	assert_eq!(batched(&mut members[0]), 0, "the forget pass must drain every batch");
	assert!(queue(&mut members[0]).is_empty());
	assert_eq!(kept(&mut node, &mut members[0], BTC, 0..10), [5, 6, 7, 8, 9]);
}

#[test]
fn a_never_sealing_carry_member_lists_no_window_in_the_seal_index() {
	// Without this a member that nothing ever seals writes one seal index row per window that no one reads or
	// removes.
	let mut node = Counted::default();
	let mut members = [never_sealing(TICK, millis(2 * WINDOW))];
	members[0].engine.never_seals();

	open(&mut node, &mut members, BTC, 0..6);
	open(&mut node, &mut members, ETH, 2..5);
	trade(&mut node, &mut members, &[(ADD, BTC, 4, 2, 9.0), (DEL, ETH, 3, 1, 4.0)]);

	assert!(
		kept(&mut node, &mut members[0], BTC, 0..6).contains(&5),
		"precondition: the newest window of the pair must be held"
	);
	assert_eq!(seal_rows(&mut members[0]), 0, "nothing reads the seal index of a member that never seals");
	assert_eq!(earliest(&mut members[0]), None, "a member that never seals must know no earliest seal");
	assert_eq!(
		staged().earliest_seal(&mut members[0].store).expect("the earliest seal reads"),
		None,
		"the stored index must agree with the engine's memory"
	);
}
