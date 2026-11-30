// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{datetime::DateTime, duration::Duration};

use super::*;
use crate::{
	factory::coord::event_coord_at_millis,
	window::{coord::ByDateTime, span::WindowSpan},
};

fn ms(millis: u64) -> Duration {
	Duration::from_milliseconds_const(millis as i64)
}

fn starts(coord: ByDateTime) -> Vec<ByDateTime> {
	WindowSpan::covering(coord, ms(1_000), ms(250))
		.expect("a coordinate near the epoch has every window end before the maximum")
		.into_iter()
		.map(|span| span.start)
		.collect()
}

fn at(millis: i64) -> ByDateTime {
	ByDateTime(DateTime::from_millis(millis))
}

#[test]
fn a_zero_slide_cannot_be_constructed_at_all() {
	assert!(!fits_slide(ms(1_000), ms(0)));
}

#[test]
fn a_slide_that_does_not_fit_inside_the_window_is_refused() {
	assert!(!fits_slide(ms(1_000), ms(1_000)));
}

#[test]
fn a_time_coordinate_lands_in_every_window_whose_span_still_covers_it() {
	assert_eq!(starts(event_coord_at_millis(5_000)), vec![at(4_250), at(4_500), at(4_750), at(5_000)]);
}

#[test]
fn the_earliest_instants_produce_windows_that_start_before_the_epoch() {
	assert_eq!(starts(event_coord_at_millis(0)), vec![at(-750), at(-500), at(-250), at(0)]);
	assert_eq!(starts(event_coord_at_millis(250)), vec![at(-500), at(-250), at(0), at(250)]);
}

#[test]
fn no_coordinate_ever_lands_in_zero_windows() {
	for instant in (0..4_000).step_by(37) {
		assert!(!starts(event_coord_at_millis(instant)).is_empty(), "instant {instant} joined no window");
	}
}

#[test]
fn a_time_window_span_covers_exactly_the_size_it_was_built_with() {
	let spans = WindowSpan::covering(event_coord_at_millis(4_250), ms(1_000), ms(250))
		.expect("a coordinate near the epoch has every window end before the maximum");
	let span = spans.iter().find(|span| span.start == at(4_250)).expect("the window starting at the coordinate");

	assert_eq!(span.start, ByDateTime(DateTime::from_millis(4_250)));
	assert_eq!(span.end, ByDateTime(DateTime::from_millis(5_250)));
}
