// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_core::interface::change::Change;
use reifydb_sdk::flow::operator::windowed::plain::PlainDriver;
use reifydb_testing_sdk::{builders::TestChangeBuilder, in_process::harness::InProcessOperatorHarness};
use reifydb_value::value::{datetime::DateTime, diff_type::DiffType};

use crate::sdk::{
	members::{
		Probe, SIZES, STATES, group_with, input_row, probe, rows_of, single_with, state_keys_of, window_order,
	},
	output_layout,
};

const DROP: u64 = 2_000;

type InProcessProbe = InProcessOperatorHarness<PlainDriver<Probe>>;

enum Step {
	Apply(Change),
	Watermark(u64),
}

fn steps() -> Vec<Step> {
	let change = TestChangeBuilder::new;
	vec![
		Step::Apply(
			change().insert(input_row(1, "BTC", 0, 10.0)).insert(input_row(2, "ETH", 1_500, 5.0)).build(),
		),
		Step::Apply(change().insert(input_row(3, "BTC", 500, 5.0)).build()),
		Step::Apply(change().update(input_row(3, "BTC", 500, 5.0), input_row(3, "BTC", 500, 7.0)).build()),
		Step::Apply(
			change().remove(input_row(1, "BTC", 0, 10.0)).remove(input_row(3, "BTC", 500, 7.0)).build(),
		),
		Step::Apply(change().insert(input_row(4, "BTC", 100, 3.0)).build()),
		Step::Apply(change().insert(input_row(5, "BTC", 9_000, 1.0)).build()),
		Step::Watermark(9_000),
		Step::Apply(change().insert(input_row(6, "BTC", 200, 99.0)).build()),
		Step::Watermark(200_000),
		Step::Apply(change().insert(input_row(7, "BTC", 300, 1.0)).build()),
	]
}

#[test]
fn a_group_emits_what_three_single_views_emit_over_the_same_input() {
	// Fails when members share one row number counter: member row numbers leave the single views'.
	let mut group = probe(1, group_with(DROP));
	let mut singles = SIZES.map(|size| probe(1, single_with(size, DROP)));
	let mut compared = 0;

	for (at, step) in steps().into_iter().enumerate() {
		match step {
			Step::Apply(change) => {
				let members =
					group.apply_members(change.clone()).expect("a member node emits per member");
				assert_eq!(members.len(), singles.len());
				for (member, (single, emitted)) in singles.iter_mut().zip(members).enumerate() {
					let alone = single.apply(change.clone()).expect("a single view emits to all");
					assert_eq!(emitted.diffs, alone.diffs, "step {at}, member {member}");
					assert_eq!(emitted.changed_at, alone.changed_at, "step {at}, member {member}");
					compared += alone.diffs.len();
				}
			}
			Step::Watermark(ms) => {
				let fired =
					group.advance_flow_watermark(DateTime::from_millis(ms as i64)).expect("timers");
				let alone: usize = singles
					.iter_mut()
					.map(|single| {
						single.advance_flow_watermark(DateTime::from_millis(ms as i64))
							.expect("timers")
					})
					.sum();
				assert_eq!(
					fired, alone,
					"step {at}: the group fires the timers its three single views fire"
				);
			}
		}
	}
	assert_eq!(compared, 21, "the steps must reach open, update, remove, reopen, late row and seal");
}

#[test]
fn each_member_seals_and_forgets_at_its_own_time() {
	// Fails when the member byte leaves the timer key: a seal fires for the wrong member or for none.
	let mut group = probe(1, group_with(DROP));
	let layout = output_layout(&group);
	let apply = |group: &mut InProcessProbe, rn: u64, at_ms: u64, size: f64| {
		let change = TestChangeBuilder::new().insert(input_row(rn, "BTC", at_ms, size)).build();
		InProcessProbe::apply_members(group, change).expect("a member node emits per member")
	};
	let held = |group: &InProcessProbe| STATES.map(|state| state_keys_of(group, state));

	apply(&mut group, 1, 0, 10.0);
	let opened = held(&group);
	let timer_keys: BTreeSet<Vec<u8>> = group.armed_timers().into_iter().map(|timer| timer.key).collect();
	assert_eq!(timer_keys, BTreeSet::from([vec![0], vec![1], vec![2]]), "each member arms under its own byte");

	group.advance_flow_watermark(DateTime::from_millis(9_000)).expect("the second's seal fires");
	let after_second = held(&group);
	assert!(after_second[0] < opened[0], "the one second window is forgotten once its drop has passed");
	assert_eq!(after_second[1..], opened[1..], "the minute and the hour windows are still open");
	let late = apply(&mut group, 2, 200, 5.0);
	assert!(late[0].diffs.is_empty(), "the sealed one second window refuses the late row");
	assert_eq!(rows_of(&layout, &late[1]), [(DiffType::Update, "BTC".to_string(), window_order(0), 15.0)]);
	assert_eq!(rows_of(&layout, &late[2]), [(DiffType::Update, "BTC".to_string(), window_order(0), 15.0)]);

	let open = held(&group);
	group.advance_flow_watermark(DateTime::from_millis(200_000)).expect("the minute's seal fires");
	let after_minute = held(&group);
	assert!(after_minute[1] < open[1], "the minute window is forgotten once its drop has passed");
	assert_eq!(after_minute[2], open[2], "the hour window is still open");
	let later = apply(&mut group, 3, 300, 1.0);
	assert!(later[0].diffs.is_empty() && later[1].diffs.is_empty(), "both sealed members refuse the row");
	assert_eq!(rows_of(&layout, &later[2]), [(DiffType::Update, "BTC".to_string(), window_order(0), 16.0)]);
	let drops = group.sample().expect("a windowed driver reports a sample").drops;
	assert_eq!(drops.rows_in_sealed_windows, Some(3), "one refusal for the second, two for the minute");
}
