// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use super::*;

#[test]
fn a_dirty_mark_reset_never_rewinds_what_an_unchecked_bulk_committed() {
	race_unchecked_bulks(|actor, _, series| {
		actor.reset_dirty_mark(series, Partition::default()).expect("the reset commits");
	});
}

#[test]
fn a_dirty_mark_clear_never_rewinds_what_an_unchecked_bulk_committed() {
	let cleared = Cell::new(0u64);
	race_unchecked_bulks(|actor, engine, series| {
		let observed = stored_metadata(engine);
		actor.clear_dirty_mark(series, Partition::default(), &observed).expect("the clear commits");
		let after = stored_metadata(engine);
		if observed.dirty_from_key < observed.dirty_to_key
			&& after.dirty_from_key == u64::MAX
			&& after.dirty_to_key == 0
		{
			cleared.set(cleared.get() + 1);
		}
	});
	assert!(cleared.get() > 0, "no clear wrote during the race, so nothing was tested");
}
