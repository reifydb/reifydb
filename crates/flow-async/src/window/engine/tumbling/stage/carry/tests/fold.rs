// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_value::factory::time::millis;

use super::{
	ADD, BTC, Carried, Counted, Out, TICK, WINDOW, carried, close, forget_pass, kept, mapped, never_sealing, trade,
	window_at,
};
use crate::window::{coord::ByDateTime, span::WindowSpan};

fn needs_carry(
	_group: &u32,
	span: WindowSpan<ByDateTime>,
	value: &BTreeMap<u64, f64>,
	prev: Option<&f64>,
) -> Option<Out> {
	(span.start == window_at(0) || prev.is_some()).then(|| (value.values().sum(), prev.copied()))
}

#[test]
fn immutable_folds_old_windows_and_forgets_row_number_mappings() {
	// Without this a view with no seal keeps a row mapping per window for ever.
	let mut node = Counted::default();
	let mut members = [never_sealing(TICK, millis(2 * WINDOW))];
	for window in 0..60 {
		trade(&mut node, &mut members, &[(ADD, BTC, window, 1, window as f64 + 1.0)]);
	}
	let mappings = mapped(&mut members[0], BTC, 0..60).len();
	assert!(
		mappings <= 4,
		"folded windows must forget their row-number mappings; found {mappings} live mappings after 60 windows"
	);
}

#[test]
fn without_immutable_every_window_accumulator_is_kept() {
	// Without this a carry view folds windows nobody asked it to fold, and a late row finds no state.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	for window in 0..60 {
		trade(&mut node, &mut members, &[(ADD, BTC, window, 1, window as f64 + 1.0)]);
	}
	assert_eq!(
		kept(&mut node, &mut members[0], BTC, 0..60).len(),
		60,
		"with no immutable the carry stage keeps every window's accumulator"
	);
}

#[test]
fn a_window_after_the_seal_still_carries_in_from_the_folded_windows() {
	// Without this a seal cuts the chain and the oldest open window restarts with no carry.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	for window in 0..10 {
		trade(&mut node, &mut members, &[(ADD, BTC, window, 1, window as f64 + 1.0)]);
	}
	close(&mut node, &mut members, 0, 9);
	forget_pass(&mut node, &mut members, 0);

	let results = trade(&mut node, &mut members, &[(ADD, BTC, 9, 2, 100.0)]);

	let window_9 = results[0].iter().find(|row| row.2 == 9).expect("window 9 recomputed");
	assert_eq!(window_9.3, (110.0, Some(9.0)), "window 9 must carry in window 8's close, not restart");
}

#[test]
fn a_window_without_output_is_not_recomputed_by_a_batch_that_does_not_touch_it() {
	// A kept slot must never publish from another window's batch, otherwise keeping it changes the emitted rows.
	let mut node = Counted::default();
	let mut members = [Carried {
		build: needs_carry,
		..carried(TICK, 1)
	}];
	let silent = trade(&mut node, &mut members, &[(ADD, BTC, 1, 1, 1.0)]);
	assert!(silent[0].is_empty(), "precondition: the later window has no carry yet and publishes nothing");

	let late = trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 1.0)]);

	assert_eq!(late[0].iter().map(|row| row.2).collect::<Vec<_>>(), vec![0]);
}
