// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Routing;
use crate::{
	accumulator::{AccumulatorEvents, AccumulatorOp},
	coord::{ByU8, SlotSpan},
	span::WindowSpan,
};

const SIZE: u64 = 10;

type Routes = Routing<u32, ByU8, Vec<i64>>;

fn span(slot: u64) -> WindowSpan<ByU8> {
	WindowSpan::for_coord(ByU8(slot), SlotSpan::of(SIZE))
}

fn events(ops: &[(AccumulatorOp, i64)]) -> AccumulatorEvents<Vec<i64>> {
	let mut events = AccumulatorEvents::new();
	for (op, contribution) in ops {
		events.push(*op, *contribution);
	}
	events
}

#[test]
fn a_window_seen_again_keeps_its_first_place_and_all_its_events_in_order() {
	// The place in the list is the number of the window, so a later row must never move it or add a second entry.
	let mut routes = Routes::new(SlotSpan::of(SIZE), None);
	routes.push(AccumulatorOp::Add, &2, Some(ByU8(15)), &1).expect("the row routes");
	routes.push(AccumulatorOp::Add, &1, Some(ByU8(3)), &2).expect("the row routes");
	routes.push(AccumulatorOp::Add, &2, Some(ByU8(4)), &3).expect("the row routes");
	routes.push(AccumulatorOp::Remove, &2, Some(ByU8(12)), &4).expect("the row routes");

	let routed = routes.finish();

	let places: Vec<(u32, WindowSpan<ByU8>)> =
		routed.windows.iter().map(|window| (window.group, window.span)).collect();
	assert_eq!(places, vec![(2, span(15)), (1, span(3)), (2, span(4))]);
	assert_eq!(
		format!("{:?}", routed.windows[0].events),
		format!("{:?}", events(&[(AccumulatorOp::Add, 1), (AccumulatorOp::Remove, 4)]))
	);
}

#[test]
fn the_latest_time_of_a_window_is_the_newest_added_row_and_never_a_removed_one() {
	// A removed row must not set the time, otherwise a window that never got a row looks like it has one.
	let mut routes = Routes::new(SlotSpan::of(SIZE), None);
	routes.push(AccumulatorOp::Add, &1, Some(ByU8(6)), &1).expect("the row routes");
	routes.push(AccumulatorOp::Add, &1, Some(ByU8(2)), &1).expect("the row routes");
	routes.push(AccumulatorOp::Remove, &1, Some(ByU8(9)), &1).expect("the row routes");
	routes.push(AccumulatorOp::Remove, &2, Some(ByU8(9)), &1).expect("the row routes");
	routes.retract_span(&3, span(0), &1);

	let routed = routes.finish();

	let latest: Vec<(u32, Option<ByU8>)> =
		routed.windows.iter().map(|window| (window.group, window.latest)).collect();
	assert_eq!(latest, vec![(1, Some(ByU8(6))), (2, None), (3, None)]);
}
