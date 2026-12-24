// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn two_pass(samples: &[f64]) -> (f64, f64) {
	let n = samples.len() as f64;
	let mean = samples.iter().sum::<f64>() / n;
	let var = samples.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n - 1.0);
	(mean, var.sqrt())
}

fn close(a: f64, b: f64) -> bool {
	(a - b).abs() <= 1e-9 * b.abs().max(1.0)
}

fn pushed(samples: &[f64]) -> Welford {
	let mut w = Welford::default();
	for &x in samples {
		w.push(x);
	}
	w
}

#[test]
fn two_samples_give_their_mean_and_sample_stddev() {
	let w = pushed(&[10.0, 20.0]);
	assert_eq!(w.mean(), Some(15.0));
	assert!(close(w.stddev_sample().unwrap(), 50.0_f64.sqrt()));
}

#[test]
fn one_sample_has_a_mean_but_no_sample_stddev() {
	let w = pushed(&[42.0]);
	assert_eq!(w.mean(), Some(42.0));
	assert_eq!(w.stddev_sample(), None);
	assert_eq!(Welford::default().mean(), None);
}

#[test]
fn large_values_with_a_small_spread_keep_their_stddev() {
	let samples: Vec<f64> = (0..11).map(|i| 1e9 + i as f64).collect();
	let w = pushed(&samples);
	let (mean, stddev) = two_pass(&samples);
	assert!(close(w.mean().unwrap(), mean));
	assert!(close(w.stddev_sample().unwrap(), stddev), "{} vs {stddev}", w.stddev_sample().unwrap());
}

#[test]
fn every_split_merges_to_the_two_pass_result() {
	let samples = [3.5, -1.0, 8.25, 0.0, 12.0, 7.5, 7.5];
	let (mean, stddev) = two_pass(&samples);
	for cut in 0..=samples.len() {
		let mut older = pushed(&samples[..cut]);
		older.merge(&pushed(&samples[cut..]));
		assert_eq!(older.count(), samples.len() as u64);
		assert!(close(older.mean().unwrap(), mean), "cut {cut}");
		assert!(close(older.stddev_sample().unwrap(), stddev), "cut {cut}");
	}
}
