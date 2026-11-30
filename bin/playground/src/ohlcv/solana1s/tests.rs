// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{Class, DAY_SECONDS, SecondConfig, activity, asset, samples, stratum_bounds};

fn small() -> SecondConfig {
	SecondConfig {
		frequent: 200,
		infrequent: 1_000,
		sample_frequent: 20,
		sample_infrequent: 10,
		days: 1,
		..SecondConfig::default()
	}
}

#[test]
fn the_start_aligns_with_every_bucket_width() {
	// Buckets are floor(key / width) * width; a misaligned start splits the first day across two buckets
	// and makes widths incomparable.
	let cfg = SecondConfig::default();
	for days in 1..=7 {
		assert_eq!(cfg.start % (days * DAY_SECONDS), 0, "{days} days");
	}
}

#[test]
fn the_activity_skew_matches_the_target() {
	// The bench assumes the top asset trades almost every second and the median frequent asset about one in
	// ten; a different skew changes every extrapolated total.
	let cfg = SecondConfig::default();
	assert!((activity(&cfg, 1) - 1.0).abs() < 1e-12);
	let median = activity(&cfg, cfg.frequent / 2);
	assert!((0.09..0.11).contains(&median), "{median}");
}

#[test]
fn strata_cover_every_frequent_rank_exactly_once() {
	// Extrapolation multiplies each sampled asset by its stratum size; gaps or overlaps would miscount the
	// population.
	for (population, strata) in [(10_000, 500), (200, 20), (5, 10), (1, 1)] {
		let bounds = stratum_bounds(population, strata);
		assert_eq!(bounds[0], 1);
		assert_eq!(*bounds.last().unwrap(), population + 1);
		assert!(bounds.windows(2).all(|w| w[0] < w[1]));
		assert_eq!(bounds.len() as u32 - 1, strata.min(population));
	}
	let cfg = SecondConfig::default();
	let picked = samples(&cfg);
	let weight = |class| picked.iter().filter(|s| s.class == class).map(|s| s.weight).sum::<f64>();
	assert_eq!(weight(Class::Frequent), cfg.frequent as f64);
	assert_eq!(weight(Class::Infrequent), cfg.infrequent as f64);
}

#[test]
fn every_bar_is_consistent_ohlc_on_strictly_increasing_seconds() {
	// Keys must be unique seconds inside the window, and the wick transform stores unsigned wicks.
	let cfg = small();
	for sample in samples(&cfg) {
		let pool = asset(&cfg, &sample);
		let b = &pool.bars;
		assert!(b.slot.windows(2).all(|w| w[0] < w[1]), "{sample:?}");
		for i in 0..b.slot.len() {
			assert!(b.slot[i] >= cfg.start && b.slot[i] < cfg.start + DAY_SECONDS, "{sample:?}");
			assert!(b.low[i] >= 1, "{sample:?} bar {i}");
			assert!(b.low[i] <= b.open[i].min(b.close[i]), "{sample:?} bar {i}");
			assert!(b.high[i] >= b.open[i].max(b.close[i]), "{sample:?} bar {i}");
		}
	}
}

#[test]
fn infrequent_assets_trade_within_the_configured_seconds_per_day() {
	// The infrequent class is defined by 20 to 100 active seconds per day; more would blur the two classes.
	let cfg = small();
	for sample in samples(&cfg).iter().filter(|s| s.class == Class::Infrequent) {
		let rows = asset(&cfg, sample).bars.slot.len() as u32;
		assert!((20..=100).contains(&rows), "{sample:?} {rows}");
	}
}

#[test]
fn the_top_frequent_asset_trades_every_second() {
	// Without a dense head the per-asset blocks of the busiest assets would not be measured at all.
	let cfg = small();
	let top = samples(&cfg).into_iter().find(|s| s.class == Class::Frequent && s.rank == 1).unwrap();
	assert_eq!(asset(&cfg, &top).bars.slot.len() as u64, DAY_SECONDS);
}

#[test]
fn the_generator_is_deterministic() {
	// Profiles and widths are compared on the same data; a different draw per run would mix noise into the
	// comparison.
	let cfg = small();
	for sample in samples(&cfg) {
		let (a, b) = (asset(&cfg, &sample), asset(&cfg, &sample));
		assert_eq!(a.bars.slot, b.bars.slot);
		assert_eq!(a.bars.close, b.bars.close);
		assert_eq!(a.bars.volume, b.bars.volume);
	}
}
