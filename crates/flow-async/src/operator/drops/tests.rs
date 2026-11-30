// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn a_noted_drop_accumulates_and_a_zero_drop_does_not() {
	let drops = DropCounter::new(OperatorId(7), "test");
	assert_eq!(drops.total(), 0, "a fresh counter has dropped nothing");

	drops.note(0);
	assert_eq!(drops.total(), 0, "noting zero drops must not move the counter");

	drops.note(2);
	drops.note(1);
	assert_eq!(drops.total(), 3, "notes accumulate rather than replace");
}

#[test]
fn the_warn_stride_is_crossed_exactly_once_per_thousand_however_the_drops_arrive() {
	fn warns(notes: &[u64]) -> usize {
		let drops = DropCounter::new(OperatorId(1), "test");
		let mut warned = 0;
		for &n in notes {
			let before = drops.total();
			drops.note(n);
			let after = drops.total();
			if n > 0 && (before == 0 || before / WARN_STRIDE != after / WARN_STRIDE) {
				warned += 1;
			}
		}
		warned
	}

	let one_at_a_time: Vec<u64> = vec![1; 2_500];
	assert_eq!(warns(&one_at_a_time), 3, "2500 single drops cross 0, 1000 and 2000");
	assert_eq!(warns(&[2_500]), 1, "the same 2500 drops in one batch warn once");
	assert_eq!(warns(&[999, 1]), 2, "a batch that lands exactly on the stride still warns");
}
