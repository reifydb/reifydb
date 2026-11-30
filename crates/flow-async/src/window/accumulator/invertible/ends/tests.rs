// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn pushed(entries: &[(u64, i64)]) -> Ends<u64, i64> {
	let mut ends = Ends::default();
	for (k, v) in entries {
		ends.push(k, v);
	}
	ends
}

#[test]
fn pushes_keep_the_first_the_previous_and_the_newest() {
	let ends = pushed(&[(1, 10), (2, 20), (3, 30)]);
	assert_eq!(ends.first(), Some(&(1, 10)));
	assert_eq!(ends.prev(), Some(&(2, 20)));
	assert_eq!(ends.newest(), Some(&(3, 30)));
	assert_eq!(ends.count(), 3);
}

#[test]
fn a_single_entry_is_first_and_newest_with_no_previous() {
	let ends = pushed(&[(7, 70)]);
	assert_eq!(ends.first(), Some(&(7, 70)));
	assert_eq!(ends.prev(), None);
	assert_eq!(ends.newest(), Some(&(7, 70)));
}

#[test]
fn every_three_way_split_appends_to_the_sequential_push() {
	let entries: Vec<(u64, i64)> = (0..6).map(|k| (k, k as i64 * 11)).collect();
	let whole = pushed(&entries);
	for a in 0..=entries.len() {
		for b in a..=entries.len() {
			let mut older = pushed(&entries[..a]);
			older.append(&pushed(&entries[a..b]));
			older.append(&pushed(&entries[b..]));
			assert_eq!(older, whole, "split {a} {b}");
		}
	}
}
