// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rand::SeedableRng;

use super::*;

fn rng(seed: u64) -> StdRng {
	StdRng::seed_from_u64(seed)
}

#[test]
fn a_uniform_batch_draws_exactly_what_the_windowed_mix_used_to() {
	let mut a = rng(99);
	let mut b = rng(99);
	let drawn: Vec<u32> = (0..32)
		.map(|_| {
			BatchSize::Uniform {
				min: 1,
				max: 6,
			}
			.draw(&mut a)
		})
		.collect();
	let expected: Vec<u32> = (0..32).map(|_| b.random_range(1..=6u32)).collect();
	assert_eq!(drawn, expected, "a uniform batch must be the same draw it replaced");
}

#[test]
fn a_uniform_batch_never_draws_below_its_min() {
	let mut stream = rng(2024);
	let drawn: Vec<u32> = (0..400)
		.map(|_| {
			BatchSize::Uniform {
				min: 5,
				max: 20,
			}
			.draw(&mut stream)
		})
		.collect();
	assert!(drawn.iter().all(|n| (5..=20).contains(n)), "a draw escaped the min: {drawn:?}");
	assert!(drawn.iter().any(|n| *n < 20), "the draw must vary, not pin to the ceiling");
}

#[test]
fn an_inverted_uniform_bound_still_draws_its_min() {
	let mut stream = rng(5);
	assert_eq!(
		BatchSize::Uniform {
			min: 9,
			max: 2,
		}
		.draw(&mut stream),
		9
	);
}

#[test]
fn a_constant_batch_draws_nothing_from_the_stream() {
	let mut stream = rng(7);
	let before: u64 = stream.random();
	let mut probe = rng(7);
	let _: u64 = probe.random();
	assert_eq!(BatchSize::Constant(4).draw(&mut probe), 4);
	let after: u64 = probe.random();
	let mut control = rng(7);
	let _: u64 = control.random();
	let control_next: u64 = control.random();
	assert_eq!(after, control_next, "a constant batch must leave the stream untouched");
	assert_eq!(
		before,
		{
			let mut c = rng(7);
			c.random::<u64>()
		},
		"sanity: same seed, same first draw"
	);
}

#[test]
fn a_geometric_batch_stays_inside_its_bound_and_favours_small_batches() {
	let mut stream = rng(4242);
	let drawn: Vec<u32> = (0..400)
		.map(|_| {
			BatchSize::Geometric {
				p: 0.4,
				max: 8,
			}
			.draw(&mut stream)
		})
		.collect();
	assert!(drawn.iter().all(|n| (1..=8).contains(n)), "every draw must respect the bound");
	let ones = drawn.iter().filter(|n| **n == 1).count();
	let maxed = drawn.iter().filter(|n| **n == 8).count();
	assert!(ones > maxed, "a geometric batch must favour small batches, got {ones} ones and {maxed} maxed");
	assert!(maxed > 0, "the tail must still reach the bound sometimes");
}

#[test]
fn primitives_are_off_by_default_so_a_windowed_scenario_draws_nothing_extra() {
	let scenario = Scenario::windowed(10, 6, 1_000, 2_000);
	assert!(!Scenario::rolls(scenario.duplicate_update_burst));
	assert!(!Scenario::rolls(scenario.update_as_remove_insert));
	assert_eq!(scenario.live_max, None);
	assert_eq!(
		scenario.batch,
		BatchSize::Uniform {
			min: 1,
			max: 6,
		}
	);
}

#[test]
fn a_mixed_scenario_has_no_clock_dimension_to_advance() {
	let scenario = Scenario::mixed(200);
	assert_eq!(scenario.tick_pct, 0);
	assert_eq!(scenario.coord_span_ms, 0);
	assert_eq!(scenario.drain_at_ms, 0);
	assert!(scenario.mixed_batches, "a mixed scenario must pack its operations into one change");
}

#[test]
fn disabling_an_operation_zeroes_its_share_rather_than_leaving_it_enabled() {
	let insert_only = Scenario::mixed(10).with_ops(SupportedOps::insert_only());
	assert_eq!(insert_only.remove_pct, 0);
	assert_eq!(insert_only.update_pct, 0);

	let no_remove = Scenario::mixed(10).with_ops(SupportedOps::no_remove());
	assert_eq!(no_remove.remove_pct, 0);
	assert!(no_remove.update_pct > 0);

	let all = Scenario::mixed(10).with_ops(SupportedOps::all());
	assert!(all.remove_pct > 0 && all.update_pct > 0);
}

#[test]
fn enabling_a_mutation_without_insert_is_unreachable() {
	assert!(!SupportedOps {
		insert: false,
		update: true,
		remove: false,
	}
	.is_reachable());
	assert!(!SupportedOps {
		insert: false,
		update: false,
		remove: true,
	}
	.is_reachable());
	assert!(SupportedOps::all().is_reachable());
	assert!(SupportedOps::insert_only().is_reachable());
	assert!(
		SupportedOps {
			insert: false,
			update: false,
			remove: false,
		}
		.is_reachable(),
		"an all-disabled configuration is useless but not unreachable"
	);
}
