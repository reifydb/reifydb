// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn last_value_is_last_write_wins() {
	let mut lv: LastValue<i64> = LastValue::default();
	assert!(lv.is_empty());
	lv.add(&[10]);
	lv.add(&[20]);
	assert_eq!(lv.finalize(), Some(20));
	lv.remove(&[20]);
	assert!(lv.is_empty());
	assert_eq!(lv.finalize(), None);
}

#[test]
fn last_value_remove_of_a_superseded_value_keeps_the_current_one() {
	let mut lv: LastValue<i64> = LastValue::default();
	lv.add(&[10]);
	lv.add(&[20]);
	lv.remove(&[10]);
	assert_eq!(lv.finalize(), Some(20), "removing a superseded value must not clear the current one");
}

#[test]
fn merge_takes_the_other_value_when_it_has_one() {
	let mut earlier: LastValue<i64> = LastValue::default();
	earlier.add(&[1]);
	let mut later: LastValue<i64> = LastValue::default();
	later.add(&[2]);
	earlier.merge(&later);
	assert_eq!(earlier.finalize(), Some(2));

	let mut empty: LastValue<i64> = LastValue::default();
	empty.merge(&later);
	assert_eq!(empty.finalize(), Some(2));
}

#[test]
fn merge_of_an_empty_other_keeps_the_current_value() {
	let mut current: LastValue<i64> = LastValue::default();
	current.add(&[7]);
	current.merge(&LastValue::default());
	assert_eq!(current.finalize(), Some(7));

	let mut both_empty: LastValue<i64> = LastValue::default();
	both_empty.merge(&LastValue::default());
	assert!(both_empty.is_empty());
}
