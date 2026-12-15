// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Differential chaos for the tumbling carry-forward driver. Output depends on the prior
//! window's carried close, so the carry must rotate exactly once per boundary crossing and
//! survive Updates and Removes inside the current window.

use reifydb_core::{
	common::{WindowKind, WindowSize},
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_sdk::flow::operator::windowed::row::{Carry, RowDriver};
use reifydb_testing_chaos::operator::scenario::{Scenario, SupportedOps};
use reifydb_testing_sdk::chaos::{
	ChaosHarness,
	accumulator_oracle::tumbling_carry_accumulator_oracle,
	runner::ChaosOutcome,
	schema::KeyStrategy,
	strategy::{ColumnSampler, samplers},
};
use reifydb_value::{factory::time::millis, value::Value};

use super::common::{self, TwapCarry};

fn window_key() -> Vec<String> {
	vec!["group".to_string(), "window_start".to_string()]
}

fn window_with(immutable: Option<u64>) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(millis(common::WINDOW)),
			},
			immutable.map(|span| WithSpan::Duration(millis(span))),
		),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		forget: None,
	}
}

fn price_sampler(none_values: bool) -> ColumnSampler {
	if none_values {
		common::maybe_none_f64(10.0, 500.0)
	} else {
		samplers::f64_range(10.0..500.0)
	}
}

fn run(none_values: bool, scenario: Scenario, seed: u64, immutable: Option<u64>) -> ChaosOutcome {
	ChaosHarness::<RowDriver<TwapCarry, Carry>>::builder()
		.with_input_shape(common::carry_shape(none_values))
		.with_output_shape(common::carry_out_shape())
		.with_key_strategy(KeyStrategy::Sequential)
		.with_output_key(["group", "window_start"])
		.with_time_column("ts")
		.with_column("group", samplers::utf8_choices(&["BTC", "ETH", "SOL"]))
		.with_column("ts", samplers::u64_range(0..300))
		.with_column("price", price_sampler(none_values))
		.with_scenario(scenario)
		.with(window_with(immutable))
		.with_oracle(move |ctx, batches| {
			tumbling_carry_accumulator_oracle(
				&TwapCarry,
				&common::settings(&window_with(immutable)),
				ctx,
				batches,
				&window_key(),
			)
		})
		.seed(seed)
		.build()
		.expect("build carry harness")
		.run()
}

#[test]
fn carry_matches_across_configs_and_seeds() {
	for &seed in &common::SEEDS {
		{
			for immutable in [None, Some(90)] {
				run(false, common::baseline(150, SupportedOps::insert_only()), seed, immutable)
					.assert_matches();
				run(false, common::baseline(150, SupportedOps::no_remove()), seed, immutable)
					.assert_matches();
				run(false, common::baseline(150, SupportedOps::no_update()), seed, immutable)
					.assert_matches();
				run(false, common::baseline(200, SupportedOps::all()), seed, immutable)
					.assert_matches();
				run(false, common::full_chaos(250), seed, immutable).assert_matches();
			}
		}
	}
}

#[test]
fn carry_handles_none_inputs() {
	for &seed in &common::SEEDS {
		{
			for immutable in [None, Some(90)] {
				run(true, common::full_chaos(200), seed, immutable).assert_matches();
			}
		}
	}
}

#[test]
fn carry_chains_across_windows() {
	// A run where nothing ever carries would match the oracle trivially without proving the
	// chain works.
	let outcome = run(false, common::baseline(250, SupportedOps::insert_only()), 42, None);
	outcome.assert_matches();
	let carried = outcome
		.oracle_table
		.rows
		.values()
		.filter(|r| matches!(r.columns.get("has_carry"), Some(Value::Bool(true))))
		.count();
	assert!(carried > 0, "expected at least one window to carry a prior close");
}

#[test]
fn carry_empty_stream_is_empty() {
	let outcome = run(false, common::baseline(0, SupportedOps::all()), 0, None);
	outcome.assert_matches();
	assert!(outcome.operator_table.is_empty());
	assert!(outcome.oracle_table.is_empty());
}
