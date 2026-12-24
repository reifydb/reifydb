// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::count::Count;

use super::*;
use crate::metrics::sample::Reading;

#[test]
fn starts_at_zero() {
	let c = Counter::new("t", "h");
	assert_eq!(c.get(), 0.0);
}

#[test]
fn inc_adds_one() {
	let c = Counter::new("t", "h");
	c.inc();
	c.inc();
	c.inc();
	assert_eq!(c.get(), 3.0);
}

#[test]
fn add_fractional() {
	let c = Counter::new("t", "h");
	c.add(10.5);
	c.add(0.5);
	assert_eq!(c.get(), 11.0);
}

#[test]
fn read_emits_one_count_sample_under_the_instrument_name() {
	let c = Counter::new("profiler.accumulator.evictions_total", "h");
	c.add(42.0);
	let mut out = Vec::new();
	c.read(&mut out);
	assert_eq!(out.len(), 1);
	assert_eq!(out[0].scope, "profiler.accumulator.evictions_total");
	assert_eq!(out[0].metric, "value");
	assert_eq!(out[0].reading, Reading::Count(Count::new(42)));
}
