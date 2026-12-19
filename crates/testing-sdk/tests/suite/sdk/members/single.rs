// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Write;

use reifydb_sdk::flow::operator::{MountedOperator, OperatorMetadata};
use reifydb_testing_sdk::{builders::TestChangeBuilder, in_process::harness::InProcessOperatorHarness};
use reifydb_value::value::datetime::DateTime;

use crate::sdk::{
	members::{
		carry::{carried, carry_probe},
		input_row, probe, single_with, window_order,
	},
	output_layout,
};

const PLAIN_SINGLE: &[&str] = &[
	"ecfffffffffffffffe8000000218711a00e2a815c0ebc52e78174e1c3267e0affbea1d57ea3f143ad187e8b1e3cd981f5004=010380e888874301000000000000f03f000000000000f03f01",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff0000=04",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff1780000002cb50ba4000010000=",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff1d8000000218711a00e2a815c0ebc52e78174e1c3267e0affb7ffffffde78ee5ff=017ffffffde78ee5ff1d57ea3f143ad187e8b1e3cd981f5004",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffffef=c0d4e9f38e808080800100",
	"timer Seal 9223372048855775808 []",
];

const CARRY_SINGLE: &[&str] = &[
	"ecfffffffffffffffeffffffffffffffffe2a815c0ebc52e78174e1c3267e0affbe81d57ea3f143ad187e8b1e3cd981f5004=010001010180b4c4c3a1808080800100000180808080808080808001010180b4c4c3a18080808001010380e888874301000000000000f03f000000000000f03f0101000000000000284001000000000000f03f010342544380b4c4c3a18080808001000000000000f03f000000000000284001",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff0000=04",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff1780000002cb50ba4000010000=",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff1d8000000218711a00e2a815c0ebc52e78174e1c3267e0affb7ffffffde78ee5ff=017ffffffde78ee5ff1d57ea3f143ad187e8b1e3cd981f5004",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffffef=c0d4e9f38e808080800100",
	"timer Seal 9223372048855775808 []",
];

fn hex(bytes: &[u8]) -> String {
	bytes.iter().fold(String::new(), |mut out, byte| {
		write!(out, "{byte:02x}").expect("writing to a string cannot fail");
		out
	})
}

fn dump<D>(harness: &mut InProcessOperatorHarness<D>) -> Vec<String>
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	let mut rows: Vec<String> = harness
		.snapshot_state()
		.iter()
		.map(|(key, value)| format!("{}={}", hex(key.as_slice()), hex(value.as_slice())))
		.collect();
	rows.sort();
	let timers: Vec<String> = harness
		.armed_timers()
		.iter()
		.map(|timer| format!("timer {:?} {} [{}]", timer.kind, timer.due.to_order(), hex(&timer.key)))
		.collect();
	rows.into_iter().chain(timers).collect()
}

fn drive<D>(harness: &mut InProcessOperatorHarness<D>) -> Vec<usize>
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	let steps = [
		TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "ETH", 1_500, 5.0))
			.build(),
		TestChangeBuilder::new().update(input_row(1, "BTC", 0, 10.0), input_row(1, "BTC", 0, 12.0)).build(),
		TestChangeBuilder::new().insert(input_row(3, "BTC", 9_000, 1.0)).build(),
	];
	let mut diffs: Vec<usize> = steps
		.into_iter()
		.map(|step| harness.apply(step).expect("a single view emits to all").diffs.len())
		.collect();
	harness.advance_flow_watermark(DateTime::from_millis(9_000)).expect("the seal timers fire");
	let late = TestChangeBuilder::new().insert(input_row(4, "BTC", 100, 99.0)).build();
	diffs.push(harness.apply(late).expect("a single view emits to all").diffs.len());
	diffs
}

#[test]
fn a_single_plain_window_writes_the_keys_timers_and_target_it_wrote_before_member_lists() {
	// Fails when a single view goes through the member store: its state id, timer key or target changes.
	let mut plain = probe(1, single_with(1_000, 2_000));

	let diffs = drive(&mut plain);

	assert_eq!(diffs, [1, 1, 1, 0], "every step must reach the one output a single view emits to");
	assert_eq!(
		dump(&mut plain),
		PLAIN_SINGLE,
		"state rows and timers were captured from the driver at f2acaea47a, the wheel row re-captured after the raw timer key change"
	);
}

#[test]
fn a_single_carry_window_writes_the_keys_timers_and_target_it_wrote_before_member_lists() {
	// Fails when a single carry view goes through the member store: its state id, timer key or target changes.
	let mut carry = carry_probe(1, single_with(1_000, 2_000));

	let diffs = drive(&mut carry);

	assert_eq!(diffs, [1, 1, 1, 0], "every step must reach the one output a single view emits to");
	assert_eq!(
		dump(&mut carry),
		CARRY_SINGLE,
		"state rows and timers were captured from the row driver at ae0399feed, the wheel row re-captured after the raw timer key change"
	);

	// The dump pins bytes only; these trades prove the stored cell still means window 0 closed at 12 and window
	// 9000 at 1.
	let layout = output_layout(&carry);
	let mut trade = |rn: u64, at_ms: u64, size: f64| {
		let change = TestChangeBuilder::new().insert(input_row(rn, "BTC", at_ms, size)).build();
		carried(&layout, &carry.apply(change).expect("a single carry view emits"))
	};
	assert_eq!(
		trade(5, 7_500, 3.0),
		[(window_order(7_000), 3.0, Some(12.0)), (window_order(9_000), 1.0, Some(3.0))],
		"a window opened after the seal must carry in the sealed window's stored close"
	);
	assert_eq!(
		trade(6, 9_500, 1.0),
		[(window_order(9_000), 2.0, Some(3.0))],
		"the open window keeps its re-walked carry"
	);
	assert_eq!(
		trade(7, 10_000, 2.0),
		[(window_order(10_000), 2.0, Some(2.0))],
		"the next window carries in the open window's value"
	);
}
