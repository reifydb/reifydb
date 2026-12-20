// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_async::window::coord::ByDateTime;
use reifydb_value::value::{datetime::DateTime, duration::Duration, row_number::RowNumber};

use super::{RollingModel, RollingRules};

fn at(ms: i64) -> ByDateTime {
	ByDateTime(DateTime::from_epoch_millis(ms).unwrap())
}

fn model(size_ms: i64, drop_ms: i64, retract_ms: i64) -> RollingModel<i32, ByDateTime, i64> {
	RollingModel::new(RollingRules {
		size: Duration::from_milliseconds(size_ms).unwrap(),
		drop: Duration::from_milliseconds(drop_ms).unwrap(),
		retract: Duration::from_milliseconds(retract_ms).unwrap(),
	})
}

fn held(model: &RollingModel<i32, ByDateTime, i64>) -> Vec<(i32, Vec<i64>)> {
	let mut out: Vec<(i32, Vec<i64>)> = model
		.groups()
		.map(|(group, rows)| {
			let mut values: Vec<i64> = rows.into_iter().map(|(_, value)| *value).collect();
			values.sort();
			(*group, values)
		})
		.collect();
	out.sort();
	out
}

#[test]
fn a_remove_takes_the_value_the_row_holds_not_the_one_the_event_carries() {
	let mut model = model(30_000, 0, 5_000);
	model.insert(1, RowNumber(2), at(16_000), 30);
	model.insert(1, RowNumber(3), at(16_000), 5);
	model.step();
	model.insert(1, RowNumber(1), at(20_000), 10);
	model.step();
	model.update((1, RowNumber(2), at(16_000)), (1, RowNumber(2), at(19_000), 50));
	model.step();
	assert_eq!(held(&model), vec![(1, vec![5, 10, 30])], "the update past the seal line must be dropped");

	model.remove(1, RowNumber(2), at(19_000));
	model.step();
	assert_eq!(held(&model), vec![(1, vec![5, 10])]);
}

#[test]
fn a_remove_of_a_row_held_in_a_locked_pane_keeps_its_value() {
	let mut model = model(30_000, 0, 5_000);
	model.insert(1, RowNumber(2), at(10_000), 30);
	model.step();
	model.insert(1, RowNumber(1), at(20_000), 10);
	model.step();
	model.update((1, RowNumber(2), at(10_000)), (1, RowNumber(2), at(20_000), 50));
	model.step();

	model.remove(1, RowNumber(2), at(20_000));
	model.step();
	assert_eq!(held(&model), vec![(1, vec![10, 30])]);
}

#[test]
fn the_clock_cutoff_rejects_an_insert_the_group_line_alone_admits() {
	let mut model = model(30_000, 10_000, 10_000);
	model.insert(1, RowNumber(1), at(5_000), 1);
	model.step();
	model.advance_cutoff(at(10_000));

	assert!(!model.insert(1, RowNumber(2), at(8_000), 2), "8s is at or below the clock cutoff");
	assert!(model.insert(1, RowNumber(3), at(11_000), 3));
}

#[test]
fn an_emptied_group_is_forgotten_only_once_the_clock_passes_its_newest() {
	let mut model = model(30_000, 0, 0);
	model.insert(1, RowNumber(1), at(20_000), 1);
	model.step();
	model.remove(1, RowNumber(1), at(20_000));
	model.step();

	model.advance_cutoff(at(10_000));
	assert!(!model.insert(1, RowNumber(2), at(15_000), 2), "an emptied group must keep its seal line");

	model.advance_cutoff(at(20_000));
	assert!(model.insert(1, RowNumber(3), at(25_000), 3), "a forgotten group must admit from the clock alone");
	assert!(!model.insert(1, RowNumber(4), at(20_000), 4), "the clock cutoff still applies");
}

#[test]
fn a_remove_moves_newest_only_by_the_pane_it_changed_not_the_pane_it_named() {
	let mut model = model(30_000, 5_000, 5_000);
	model.insert(1, RowNumber(2), at(10_000), 30);
	model.step();
	model.insert(1, RowNumber(1), at(20_000), 10);
	model.step();
	model.update((1, RowNumber(2), at(10_000)), (1, RowNumber(2), at(25_000), 50));
	model.step();

	model.remove(1, RowNumber(2), at(25_000));
	model.step();
	assert!(model.insert(1, RowNumber(5), at(17_000), 7), "newest must stay at 20s, so 17s passes the seal line");
}

#[test]
fn a_reused_row_number_keeps_the_old_value_until_its_pane_is_cut() {
	let mut model = model(30, 0, 0);
	model.insert(1, RowNumber(26), at(80), 30);
	model.step();
	model.remove(1, RowNumber(26), at(0));
	model.step();
	model.insert(1, RowNumber(26), at(90), 50);
	model.step();
	assert_eq!(held(&model), vec![(1, vec![30, 50])]);

	model.remove(1, RowNumber(26), at(90));
	model.step();
	assert_eq!(held(&model), vec![(1, vec![30])], "the remove takes the second life only");

	model.advance_cutoff(at(80));
	assert!(held(&model).is_empty(), "the leftover dies with its pane");
}

#[test]
fn a_remove_of_a_row_whose_insert_was_dropped_changes_nothing() {
	let mut model = model(30_000, 0, 5_000);
	model.insert(1, RowNumber(3), at(17_000), 5);
	model.step();
	model.insert(1, RowNumber(1), at(20_000), 10);
	model.step();
	assert!(!model.insert(1, RowNumber(2), at(17_000), 30));
	model.step();

	model.remove(1, RowNumber(2), at(17_000));
	model.step();
	assert_eq!(held(&model), vec![(1, vec![5, 10])]);
}
