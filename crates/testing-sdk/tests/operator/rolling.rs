// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Differential chaos for the rolling driver. The ts range floors to more buckets than the
//! buffer capacity so eviction is reached on most seeds, and many event times land in the same
//! bucket so within-bucket accumulation and partial removal are reached too.

use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_sdk::flow::operator::windowed::plain::PlainDriver;
use reifydb_testing_chaos::operator::scenario::{Scenario, SupportedOps};
use reifydb_testing_sdk::chaos::{
	ChaosHarness,
	accumulator_oracle::rolling_accumulator_oracle,
	context::ChaosContext,
	runner::ChaosOutcome,
	schema::KeyStrategy,
	strategy::{ColumnSampler, samplers},
};
use reifydb_value::factory::time::millis;

use super::common::{self, RollingSum};

const IDLE_GROUPS: [&str; 12] = ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L"];

fn group_key() -> Vec<String> {
	vec!["group".to_string()]
}

fn window_with() -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(millis(
					common::ROLLING_CAPACITY as u64 * common::ROLLING_BUCKET
				)),
				lag: None,
				pane: Some(millis(common::ROLLING_BUCKET)),
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		forget: None,
	}
}

fn forgetting_with() -> ApplyWith {
	ApplyWith {
		drop: None,
		..window_with()
	}
}

fn value_sampler(none_values: bool) -> ColumnSampler {
	if none_values {
		common::maybe_none_f64(-50.0, 50.0)
	} else {
		samplers::f64_range(-50.0..50.0)
	}
}

fn run(none_values: bool, scenario: Scenario, seed: u64) -> ChaosOutcome {
	ChaosHarness::<PlainDriver<RollingSum>>::builder()
		.with_input_shape(common::rolling_shape(none_values))
		.with_output_shape(common::rolling_out_shape())
		.with_key_strategy(KeyStrategy::Sequential)
		.with_output_key(["group"])
		.with_time_column("ts")
		.with_column("group", samplers::utf8_choices(&["BTC", "ETH", "SOL"]))
		// Floors to more distinct buckets than capacity, so eviction is reachable.
		.with_column("ts", samplers::u64_range(0..100))
		.with_column("value", value_sampler(none_values))
		.with_scenario(scenario)
		.with(window_with())
		.with_oracle(move |ctx, batches| {
			rolling_accumulator_oracle(&RollingSum, &window_with(), ctx, batches, &group_key())
		})
		.seed(seed)
		.build()
		.expect("build rolling harness")
		.run()
}

fn run_forgetting(seed: u64) -> ChaosOutcome {
	ChaosHarness::<PlainDriver<RollingSum>>::builder()
		.with_input_shape(common::rolling_shape(false))
		.with_output_shape(common::rolling_out_shape())
		.with_key_strategy(KeyStrategy::Sequential)
		.with_output_key(["group"])
		.with_time_column("ts")
		.with_column("group", samplers::utf8_choices(&IDLE_GROUPS))
		.with_column("ts", samplers::u64_range(0..100))
		.with_column("value", value_sampler(false))
		.with_scenario(common::baseline(20, SupportedOps::insert_only()))
		.with(forgetting_with())
		.with_oracle(move |ctx, batches| {
			rolling_accumulator_oracle(&RollingSum, &forgetting_with(), ctx, batches, &group_key())
		})
		.seed(seed)
		.build()
		.expect("build rolling harness")
		.run()
}

#[test]
fn rolling_sum_matches_across_configs_and_seeds() {
	for &seed in &common::SEEDS {
		{
			run(false, common::baseline(150, SupportedOps::insert_only()), seed).assert_matches();
			run(false, common::baseline(150, SupportedOps::no_remove()), seed).assert_matches();
			run(false, common::baseline(150, SupportedOps::no_update()), seed).assert_matches();
			run(false, common::baseline(200, SupportedOps::all()), seed).assert_matches();
			run(false, common::full_chaos(250), seed).assert_matches();
		}
	}
}

#[test]
fn rolling_sum_handles_none_inputs() {
	for &seed in &common::SEEDS {
		{
			run(true, common::full_chaos(200), seed).assert_matches();
		}
	}
}

#[test]
fn rolling_sum_evicts_beyond_capacity() {
	// Guards against a trivially-matching run: with far more coordinates than capacity, an
	// inserts-only stream must still produce output.
	let outcome = run(false, common::baseline(300, SupportedOps::insert_only()), 7);
	outcome.assert_matches();
	assert!(!outcome.oracle_table.is_empty(), "expected rolling output rows");
}

#[test]
fn rolling_sum_empty_stream_is_empty() {
	let outcome = run(false, common::baseline(0, SupportedOps::all()), 0);
	outcome.assert_matches();
	assert!(outcome.operator_table.is_empty());
	assert!(outcome.oracle_table.is_empty());
}

#[test]
fn rolling_sum_forgets_idle_groups_at_the_drain() {
	// Without the drain forget pass the oracle keeps groups the operator removed; the no-drain replay must be
	// larger on some seed.
	let mut forgot = false;
	for &seed in &common::SEEDS {
		let outcome = run_forgetting(seed);
		outcome.assert_matches();
		let undrained = ChaosContext {
			drain_at_ms: 0,
			..outcome.context.clone()
		};
		let kept = rolling_accumulator_oracle(
			&RollingSum,
			&forgetting_with(),
			&undrained,
			&outcome.batches,
			&group_key(),
		);
		forgot |= kept.len() > outcome.oracle_table.len();
	}
	assert!(forgot, "no seed left a group idle past the drain cutoff");
}
