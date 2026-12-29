// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{WindowKind, WindowSize},
	operator_with::{ApplyWith, Windows, WithSpan},
	state::timer::TimerKind,
};
use reifydb_sdk::flow::operator::windowed::row::RowDriver;
use reifydb_testing::sdk::{
	builders::{TestChangeBuilder, operator_layout},
	in_process::harness::builder::InProcessOperatorHarnessBuilder,
};
use reifydb_value::{
	factory::time::millis,
	value::{datetime::DateTime, diff_type::DiffType},
};

use crate::sdk_suite::sdk::{
	output_layout,
	plain_rolling::{SumTumblingOnly, harness, input_fields, input_row, render},
	read,
};

fn sliding(size: u64, slide: u64, drop_span: u64) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Sliding {
				size: WindowSize::Duration(millis(size)),
				slide: WindowSize::Duration(millis(slide)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(millis(drop_span))),
		forget: None,
	}
}

fn at(ms: u64) -> u64 {
	DateTime::from_millis(ms as i64).to_order()
}

#[test]
fn a_row_lands_in_every_window_it_overlaps() {
	// a driver that pushed only one span would leave the overlapping window without the row
	let mut h = harness!(SumTumblingOnly, sliding(10, 5, 3_600_000)).expect("harness");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 107, 1.0)).build()).expect("apply");

	assert_eq!(
		render(&output_layout(&h), &out),
		vec![(DiffType::Insert, 1.0, at(100), at(110)), (DiffType::Insert, 1.0, at(105), at(115))]
	);
}

#[test]
fn a_remove_retracts_the_row_from_every_window_it_joined() {
	// a retraction that reached only one window would leave the row counted in the other
	let mut h = harness!(SumTumblingOnly, sliding(10, 5, 3_600_000)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 107, 1.0)).build()).expect("apply");
	h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 112, 2.0)).build()).expect("apply");

	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 107, 1.0)).build()).expect("apply");

	assert_eq!(
		render(&output_layout(&h), &out),
		vec![(DiffType::Update, 2.0, at(105), at(115)), (DiffType::Remove, 1.0, at(100), at(110))]
	);
}

#[test]
fn an_update_carries_each_window_s_published_row_as_its_pre() {
	// A pre equal to the post makes every downstream consumer retract the new sum instead of the old one.
	let mut h = harness!(SumTumblingOnly, sliding(10, 5, 3_600_000)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 107, 1.0)).build()).expect("apply");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 108, 2.0)).build()).expect("apply");

	let layout = output_layout(&h);
	let mut pre_post = Vec::new();
	for diff in &out.diffs {
		assert_eq!(diff.kind(), DiffType::Update);
		let (pres, posts) = (diff.pre().expect("pre"), diff.post().expect("post"));
		for i in 0..posts.len() {
			let pre = (&layout, pres, i);
			let post = (&layout, posts, i);
			pre_post.push((
				read::<f64>(pre, "sum").expect("sum"),
				read::<f64>(post, "sum").expect("sum"),
				read::<u64>(post, "start").expect("start"),
			));
		}
	}
	pre_post.sort_by_key(|(_, _, start)| *start);
	assert_eq!(pre_post, vec![(1.0, 3.0, at(100)), (1.0, 3.0, at(105))]);
}

#[test]
fn an_update_that_moves_the_coord_moves_the_row_between_windows() {
	// windows taken from the post row for both sides would leave the old windows holding the row
	let mut h = harness!(SumTumblingOnly, sliding(10, 5, 3_600_000)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 107, 1.0)).build()).expect("apply");

	let out = h
		.apply(TestChangeBuilder::new()
			.update(input_row(1, "BTC", 107, 1.0), input_row(1, "BTC", 117, 1.0))
			.build())
		.expect("apply");

	assert_eq!(
		render(&output_layout(&h), &out),
		vec![
			(DiffType::Insert, 1.0, at(110), at(120)),
			(DiffType::Insert, 1.0, at(115), at(125)),
			(DiffType::Remove, 1.0, at(100), at(110)),
			(DiffType::Remove, 1.0, at(105), at(115)),
		]
	);
}

#[test]
fn a_late_row_is_dropped_only_from_its_sealed_windows() {
	// dropping the whole row once its oldest window seals would lose it from windows still open
	let mut h = harness!(SumTumblingOnly, sliding(10, 5, 10)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 1.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(113)).expect("watermark");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 97, 2.0)).build()).expect("apply");

	assert_eq!(render(&output_layout(&h), &out), vec![(DiffType::Update, 3.0, at(95), at(105))]);
}

#[test]
fn a_row_arms_the_seal_timer_for_its_earliest_window() {
	// a timer set for the newest window keeps every older window open past its close
	let mut h = harness!(SumTumblingOnly, sliding(10, 5, 30)).expect("harness");

	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 107, 1.0)).build()).expect("apply");

	let seals: Vec<(DateTime, TimerKind)> =
		h.armed_timers().into_iter().filter(|t| t.key == b"").map(|t| (t.due, t.kind)).collect();
	assert_eq!(seals, vec![(DateTime::from_millis(141), TimerKind::Seal)]);
}

#[test]
fn a_plain_operator_accepts_a_sliding_view() {
	// a create check that still demanded tumbling would refuse every sliding view with FLOW_066
	let built = harness!(SumTumblingOnly, sliding(10, 5, 3_600_000));

	assert!(built.is_ok(), "a sliding view must build, got: {:?}", built.err().map(|err| err.to_string()));
}
