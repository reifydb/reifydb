// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{SolanaConfig, generate};

fn small() -> SolanaConfig {
	SolanaConfig {
		pools: 50,
		days: 1,
		..SolanaConfig::default()
	}
}

#[test]
fn every_bar_is_consistent_ohlc() {
	// The wick transform stores high - max(open, close) as unsigned; an inconsistent bar would overflow it.
	for pool in generate(&small()) {
		let b = &pool.bars;
		for i in 0..b.slot.len() {
			assert!(b.low[i] >= 1, "pool {} bar {i}", pool.pool_id);
			assert!(b.low[i] <= b.open[i].min(b.close[i]), "pool {} bar {i}", pool.pool_id);
			assert!(b.high[i] >= b.open[i].max(b.close[i]), "pool {} bar {i}", pool.pool_id);
		}
	}
}

#[test]
fn slots_are_strictly_increasing_bar_boundaries() {
	// Series keys must be ordered and aligned to bars, or daily buckets would split or merge bars.
	let cfg = small();
	for pool in generate(&cfg) {
		for pair in pool.bars.slot.windows(2) {
			assert!(pair[0] < pair[1], "pool {}", pool.pool_id);
		}
		for slot in &pool.bars.slot {
			assert_eq!((slot - cfg.genesis_slot) % cfg.bar_slots, 0, "pool {}", pool.pool_id);
			assert!(*slot < cfg.genesis_slot + cfg.days as u64 * cfg.day_slots());
		}
	}
}

#[test]
fn activity_is_skewed_towards_top_ranks() {
	// The long tail being sparse is the property that makes per-pool blocks tiny; without it L1 measures
	// nothing interesting.
	let cfg = small();
	let pools = generate(&cfg);
	assert_eq!(pools[0].bars.slot.len() as u64, cfg.bars_per_day());
	assert!(pools[49].bars.slot.len() < pools[0].bars.slot.len());
}

#[test]
fn the_generator_is_deterministic() {
	// Results must be reproducible across runs to compare profiles and layouts.
	let a = generate(&small());
	let b = generate(&small());
	for (x, y) in a.iter().zip(&b) {
		assert_eq!(x.bars.close, y.bars.close);
		assert_eq!(x.bars.volume, y.bars.volume);
	}
}
