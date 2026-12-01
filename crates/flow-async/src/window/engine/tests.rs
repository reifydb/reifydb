// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::operator::state::decode;
use reifydb_macro::operator_state;

use super::*;
use crate::{
	factory::coord::event_coord_at_millis,
	operator::{
		state::{seal::coord::Coord, tests::MockStore},
		state_access::set,
	},
	window::{coord::ByDateTime, span::Slot},
};

fn meta_key(index: u32) -> MetaKey {
	meta_key_for(Hash128::from(index as u128))
}

#[operator_state]
#[derive(Debug, Clone)]
struct GroupMeta<S> {
	high_water: Option<S>,
}

impl<S> HeapSize for GroupMeta<S> {
	fn heap_size(&self) -> usize {
		0
	}
}

fn sweep_stale(sweep: &mut MetaSweep, store: &mut MockStore, threshold: u64) -> usize {
	sweep.sweep_with(store, threshold, |_, _, bytes| {
		let high_water = decode::<GroupMeta<ByDateTime>>(bytes)?.high_water;
		Ok(match high_water.map(|hw| hw.order_key().to_order()) {
			Some(hw) if hw < threshold => MetaFate::Stale,
			Some(hw) => MetaFate::Survives(hw),
			None => MetaFate::Ignored,
		})
	})
	.unwrap()
}

fn seed(store: &mut MockStore, count: u32, high_water: impl Fn(u32) -> ByDateTime) {
	for index in 0..count {
		set(
			store,
			vec![(
				meta_key(index),
				GroupMeta {
					high_water: Some(high_water(index)),
				},
			)],
		)
		.expect("seeding a group meta must succeed");
	}
}

#[test]
fn a_meta_sweep_stops_at_one_page_and_resumes_past_its_cursor() {
	let mut store = MockStore::default();
	let total = META_SWEEP_PAGE as u32 + 3;
	seed(&mut store, total, |_| event_coord_at_millis(200));

	let mut sweep = MetaSweep::default();
	let threshold = event_coord_at_millis(50).to_order();

	assert_eq!(sweep_stale(&mut sweep, &mut store, threshold), 0);
	assert_eq!(store.rows_visited(), META_SWEEP_PAGE, "one call must visit at most one page");

	assert_eq!(sweep_stale(&mut sweep, &mut store, threshold), 0);
	assert_eq!(
		store.rows_visited(),
		total as usize,
		"the next call must resume past the cursor rather than rescan the first page"
	);
}

#[test]
fn a_paged_meta_sweep_publishes_the_low_water_of_every_page_it_walked() {
	let mut store = MockStore::default();
	let total = META_SWEEP_PAGE as u32 + 3;
	seed(&mut store, total, |index| {
		if index == 0 {
			event_coord_at_millis(100)
		} else {
			event_coord_at_millis(200)
		}
	});

	let mut sweep = MetaSweep::default();
	let early = event_coord_at_millis(50).to_order();
	assert_eq!(sweep_stale(&mut sweep, &mut store, early), 0);
	assert_eq!(sweep_stale(&mut sweep, &mut store, early), 0);

	let walked = store.rows_visited();
	assert_eq!(sweep_stale(&mut sweep, &mut store, event_coord_at_millis(90).to_order()), 0);
	assert_eq!(
		store.rows_visited(),
		walked,
		"a completed revolution must publish a low water the guard can skip on"
	);

	let mut forgotten = 0;
	for _ in 0..2 {
		forgotten += sweep_stale(&mut sweep, &mut store, event_coord_at_millis(150).to_order());
	}
	assert_eq!(forgotten, 1, "the group whose high water sits below the threshold is stale and must be forgotten");
}
