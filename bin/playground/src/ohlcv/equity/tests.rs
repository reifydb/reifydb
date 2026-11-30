// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{EquityConfig, generate};

#[test]
fn the_port_matches_the_reference_generator() {
	// Phase 1 numbers are only comparable with the reference harness if both generate the same bars.
	let bars = generate(&EquityConfig::default());
	assert_eq!(bars.ts.len(), 98_280);
	assert_eq!(bars.ts[0], 1_735_828_200_000_000_000);
	assert_eq!((bars.open[0], bars.high[0], bars.low[0], bars.close[0]), (500_000, 500_125, 499_925, 500_075));
	let checksum: i128 = bars.close.iter().map(|&v| v as i128).sum::<i128>()
		+ bars.volume.iter().map(|&v| v as i128).sum::<i128>()
		+ bars.high.iter().map(|&v| v as i128).sum::<i128>();
	assert_eq!(checksum, 100_646_503_893);
}

#[test]
fn every_bar_is_consistent_ohlc() {
	// The wick transform stores high - max(open, close) as unsigned; an inconsistent bar would overflow it.
	let bars = generate(&EquityConfig::default());
	for i in 0..bars.ts.len() {
		assert!(bars.low[i] <= bars.open[i].min(bars.close[i]), "bar {i}");
		assert!(bars.high[i] >= bars.open[i].max(bars.close[i]), "bar {i}");
	}
}
