// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

const HALFLIFE: i64 = 300;

const POINTS: [(i64, f64); 6] = [(0, 100.0), (60, 50.0), (60, 25.0), (420, 300.0), (900, 0.0), (1500, 80.0)];

fn at(secs: i64) -> DateTime {
	DateTime::from_epoch_secs(1_700_000_000 + secs).unwrap()
}

fn halflife() -> Duration {
	Duration::from_seconds(HALFLIFE).unwrap()
}

fn pushed(points: &[(i64, f64)]) -> DecayedSum {
	let mut sum = DecayedSum::new(halflife());
	for &(t, v) in points {
		sum.push(at(t), v);
	}
	sum
}

fn naive(points: &[(i64, f64)], at: i64) -> f64 {
	points.iter().map(|&(t, v)| v * (-((at - t) as f64) * LN_2 / HALFLIFE as f64).exp()).sum()
}

fn close(a: f64, b: f64) -> bool {
	(a - b).abs() <= 1e-9 * b.abs().max(1.0)
}

#[test]
fn one_halflife_halves_a_value() {
	let sum = pushed(&[(0, 100.0)]);
	assert!(close(sum.value_at(at(HALFLIFE)), 50.0));
	assert!(close(sum.value_at(at(0)), 100.0));
}

#[test]
fn pushes_in_any_order_match_the_naive_sum() {
	let mut reversed = POINTS;
	reversed.reverse();
	for points in [POINTS, reversed] {
		let sum = pushed(&points);
		assert_eq!(sum.count(), 6);
		assert!(close(sum.value_at(at(1500)), naive(&points, 1500)));
		assert!(close(sum.value_at(at(2000)), naive(&points, 2000)));
	}
}

#[test]
fn every_split_merges_to_the_naive_sum() {
	for cut in 0..=POINTS.len() {
		let mut older = pushed(&POINTS[..cut]);
		older.merge(&pushed(&POINTS[cut..]));
		assert_eq!(older.count(), POINTS.len() as u64, "cut {cut}");
		assert!(close(older.value_at(at(1500)), naive(&POINTS, 1500)), "cut {cut}");
	}
}

#[test]
fn an_empty_sum_is_zero_and_merges_as_identity() {
	let mut empty = DecayedSum::new(halflife());
	assert_eq!(empty.value_at(at(0)), 0.0);
	let one = pushed(&[(10, 7.0)]);
	empty.merge(&one);
	assert_eq!(empty, one);
	let mut kept = one;
	kept.merge(&DecayedSum::new(halflife()));
	assert_eq!(kept, one);
}
